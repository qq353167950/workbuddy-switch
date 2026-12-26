//! Token 刷新与保活。
//!
//! 对照 server.py `refresh_account_token` / `ensure_fresh_token` /
//! `run_keepalive_cycle`。

use serde_json::{json, Value};
use std::collections::HashMap;
use std::sync::atomic::AtomicBool;

use crate::modules::account::{build_auth_headers, load_accounts, upsert_account};
use crate::modules::config::{http_request, load_checkin_config, norm_ts, now_ms, RunFlagGuard};

static KEEPALIVE_RUNNING: AtomicBool = AtomicBool::new(false);

// ---------------------------------------------------------------- 刷新串行化（single-flight）

/// 每个 uid 一把异步互斥锁：**同一账号同一时刻只允许一次 refresh**。
///
/// 背景（实测）：refresh token 是**一次性**的 —— 第一次用它会换新 RT，旧的立即作废。
/// 若两个模块（自动签到 / 积分查询 / 旅行 / 反代请求 / 自动轮换）同时触发 refresh，
/// 都会拿同一个旧 RT 去打；第一个成功、第二个用已作废的旧 RT 去 → 上游回
/// `invalid_grant: refresh token revoked`，把整个 session 吊销 → 账号只能重登。
///
/// 加锁后：抢到锁的先「复查是否已被刷新」，若 access_token 已变则直接用新值返回，
/// 不再重复打上游。
fn refresh_lock_for(uid: &str) -> std::sync::Arc<tokio::sync::Mutex<()>> {
    use std::sync::{Arc, OnceLock};
    static LOCKS: OnceLock<
        std::sync::Mutex<HashMap<String, Arc<tokio::sync::Mutex<()>>>>,
    > = OnceLock::new();
    let map = LOCKS.get_or_init(|| std::sync::Mutex::new(HashMap::new()));
    let mut g = map.lock().unwrap_or_else(|e| e.into_inner());
    g.entry(uid.to_string())
        .or_insert_with(|| Arc::new(tokio::sync::Mutex::new(())))
        .clone()
}

/// 锁键：uid 非空用 uid；uid 缺失时回退用 id（再没有就给一个常量键）。
///
/// 🔴 之前直接 `unwrap_or("")`：**所有 uid 缺失的账号都会挤进同一把锁**，而且锁内
/// 复查的匹配条件 `a.get("uid") == account.get("uid")` 在两边都是 `None` 时为 true
/// → 会把**别人的**记录当成自己的「已刷新」，返回对方的 token → 用错号打上游 →
/// 401。真实数据里 uid 都有且唯一，但账号导入 / 手工编辑丢字段时会撞上。
fn refresh_lock_key(account: &Value) -> String {
    let non_empty = |v: Option<&Value>| {
        v.and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_string)
    };
    if let Some(uid) = non_empty(account.get("uid")) {
        return format!("uid:{uid}");
    }
    if let Some(id) = non_empty(account.get("id")) {
        return format!("id:{id}");
    }
    "unknown".to_string()
}

/// 两条账号记录是不是同一个账号（锁内复查用）。
///
/// 不再直接比 `a.get("uid") == account.get("uid")`：两边都缺 uid 时那是 `None == None`
/// → 误判成同一账号。这里 uid 都非空才按 uid 比，否则回退按 id 比，再没有就 false。
fn same_refresh_target(a: &Value, b: &Value) -> bool {
    let non_empty = |v: &Value, key: &str| {
        v.get(key)
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_string)
    };
    if let (Some(x), Some(y)) = (non_empty(a, "uid"), non_empty(b, "uid")) {
        return x == y;
    }
    matches!(
        (non_empty(a, "id"), non_empty(b, "id")),
        (Some(x), Some(y)) if x == y
    )
}

/// 刷新接口 URL：域名与路径前缀都按账号自身档位选（缺档位字段 → 国内版，零回归）。
fn refresh_url(account: &Value) -> String {
    let variant = crate::modules::account::variant_of(account);
    format!(
        "{}{}/auth/token/refresh",
        variant.api_endpoint(),
        variant.api_prefix()
    )
}

/// 构造刷新请求头：鉴权头 + 刷新会话头。
///
/// `X-Auth-Refresh-Source: plugin` 必须保留：两个档位的官方客户端刷新时都发送该头，
/// 缺失时网关会把这次刷新判定成另一个 client 来源，国际版实测返回
/// `invalid_grant: Invalid refresh token`（code 12153）。抽成纯函数是为了让单测
/// 能把这个头固定住，避免将来被顺手删掉。
fn refresh_headers(account: &Value, refresh_token: &str) -> HashMap<String, String> {
    let mut headers = build_auth_headers(account);
    headers.insert("X-Refresh-Token".to_string(), refresh_token.to_string());
    headers.insert("X-Auth-Refresh-Source".to_string(), "plugin".to_string());
    headers
}

/// 刷新单账号 token（POST /v2/plugin/auth/token/refresh），成功则落盘并返回新账号。
///
/// 刷新失败（refresh token 失效等）时给账号标记 needs_relogin，避免无限重试。
pub async fn refresh_account_token(mut account: Value) -> Value {
    let previous_access_token = account
        .get("access_token")
        .and_then(|value| value.as_str())
        .map(str::to_string);
    let rt = account
        .get("refresh_token")
        .and_then(|v| v.as_str())
        .map(|s| s.to_string())
        .unwrap_or_default();
    if rt.is_empty() {
        account["needs_relogin"] = json!(true);
        account["needs_relogin_reason"] = json!("缺少 refresh token，无法刷新，需重新登录");
        let _ = upsert_account(&account);
        return account;
    }

    // 🔴 single-flight：按「账号身份键」串行化（uid 非空用 uid，缺 uid 回退 id）。
    // refresh token 是一次性的 —— 并发两次刷新会让第二次用已作废的旧 RT 打上游
    // → `invalid_grant: refresh token revoked` → 整个 session 被吊销（实测踩过）。
    // 抢到锁后先复查「是否已被别人刷新过」。
    let lock = refresh_lock_for(&refresh_lock_key(&account));
    let _guard = lock.lock().await;
    // 复查：落盘的那条若已经被别人刷新过（access_token 变了，**或 refresh_token
    // 换了/没了**），直接返回落盘的新值，不再打一次上游。
    //
    // 之前只在 `previous_access_token == Some(...)` 时复查，且只比 access_token：
    //   - 快照没有 access_token（刚采集/登录的中间态）→ 整个复查被跳过，会用旧 RT 再打；
    //   - 只比 access_token 不够：若别人的刷新把 RT 换新而 access_token 恰好相同，
    //     也认不出「已被刷过」。
    // 现在改成：只要落盘的 RT 与我手里这把不同（或 access_token 变了）就认为已刷新。
    if let Some(fresh) = load_accounts()
        .into_iter()
        .find(|a| same_refresh_target(a, &account))
    {
        let fresh_at = fresh.get("access_token").and_then(Value::as_str);
        let fresh_rt = fresh.get("refresh_token").and_then(Value::as_str);
        let access_changed = previous_access_token
            .as_deref()
            .map(|snap| fresh_at != Some(snap))
            .unwrap_or(false);
        let rt_changed = fresh_rt != Some(rt.as_str());
        if access_changed || rt_changed {
            return fresh;
        }
    }

    let headers = refresh_headers(&account, &rt);
    // 刷新必须走账号自身档位的域名：把国际版 token 打到国内网关等于登录失效。
    let url = refresh_url(&account);
    let resp = http_request(&url, "POST", Some(json!({})), Some(&headers)).await;
    let code = resp.get("code").and_then(|v| v.as_i64()).unwrap_or(-1);
    if code != 0 && code != 200 {
        account["needs_relogin"] = json!(true);
        account["needs_relogin_reason"] = json!(format!(
            "刷新失败(code={code}): {}",
            resp.get("message")
                .or_else(|| resp.get("msg"))
                .and_then(|v| v.as_str())
                .unwrap_or("未知错误")
        ));
        let _ = upsert_account(&account);
        return account;
    }

    let data = resp.get("data").cloned().unwrap_or_else(|| json!({}));
    let new_at = data
        .get("accessToken")
        .and_then(|v| v.as_str())
        .or_else(|| data.get("access_token").and_then(|v| v.as_str()))
        .map(|s| s.to_string());
    let Some(new_at) = new_at else {
        account["needs_relogin"] = json!(true);
        account["needs_relogin_reason"] = json!("刷新响应缺少 accessToken");
        let _ = upsert_account(&account);
        return account;
    };

    account["access_token"] = json!(new_at);
    if let Some(new_rt) = data
        .get("refreshToken")
        .and_then(|v| v.as_str())
        .or_else(|| data.get("refresh_token").and_then(|v| v.as_str()))
    {
        account["refresh_token"] = json!(new_rt);
    }
    // 官方接口只返回相对 expiresIn（秒），需换算为绝对时间戳
    let new_exp = norm_ts(data.get("expiresAt").or_else(|| data.get("expires_at")));
    let new_exp = match new_exp {
        Some(v) => Some(v),
        None => data
            .get("expiresIn")
            .and_then(|v| v.as_i64())
            .map(|e| now_ms() + e * 1000),
    };
    if let Some(v) = new_exp {
        account["expiresAt"] = json!(v);
    }
    let fallback_rt_exp = norm_ts(
        account
            .get("auth_raw")
            .and_then(|a| a.get("refreshExpiresAt")),
    );
    let mut new_rt_exp = norm_ts(
        data.get("refreshExpiresAt")
            .or_else(|| data.get("refresh_expires_at")),
    );
    if new_rt_exp.is_none() {
        new_rt_exp = fallback_rt_exp;
    }
    let new_rt_exp = match new_rt_exp {
        Some(v) => Some(v),
        None => data
            .get("refreshExpiresIn")
            .and_then(|v| v.as_i64())
            .map(|e| now_ms() + e * 1000),
    };
    if let Some(v) = new_rt_exp {
        account["refreshExpiresAt"] = json!(v);
    }
    account["refreshedAt"] = json!(now_ms());
    let map = account.as_object_mut().unwrap();
    map.remove("needs_relogin");
    map.remove("needs_relogin_reason");
    let _ = upsert_account(&account);
    // Windows 不执行 apiKeyHelper；当前 CLI 账号刷新后同步 settings env。
    // 同步失败不阻断 WorkBuddy 保活；状态接口会根据 settings 与账号库是否
    // 一致显示“待同步”，避免把认证配置错误混入账号数据。
    if cfg!(windows) {
        let _ = crate::modules::codebuddy_cli::sync_windows_env_for_account(
            &account,
            previous_access_token.as_deref(),
        );
    }
    account
}

/// 惰性刷新：expiresAt 缺失或剩余 < lazy_refresh_hours 则刷新。返回最新账号。
pub async fn ensure_fresh_token(mut account: Value, cfg: &Value) -> Value {
    let lazy_h = cfg
        .get("lazy_refresh_hours")
        .and_then(|v| v.as_i64())
        .unwrap_or(24);
    let exp = account.get("expiresAt").and_then(|v| v.as_i64());
    let stale = match exp {
        Some(e) => now_ms() >= e || e - now_ms() < lazy_h * 3600 * 1000,
        None => true,
    };
    let has_rt = !account
        .get("refresh_token")
        .and_then(|v| v.as_str())
        .unwrap_or("")
        .is_empty();
    if stale && has_rt {
        account = refresh_account_token(account).await;
    }
    account
}

/// 保活检查：每天由后台循环调用一次，默认（keepalive_days <= 0）无条件刷新
/// 全部带 refresh token 的账号；keepalive_days > 0 时仅刷新剩余不足该天数的账号。
///
/// 高频保活是为了避免官方服务端清理闲置的 refresh 会话——曾出现闲置数天后
/// 刷新返回 12153 invalid_grant（Session doesn't have required client）导致
/// 账号被迫重新登录。
pub async fn run_keepalive_cycle() -> Value {
    let Some(_guard) = RunFlagGuard::try_acquire(&KEEPALIVE_RUNNING) else {
        return json!({"skipped": "already_running"});
    };
    let cfg = load_checkin_config();
    let keep_days = cfg
        .get("keepalive_days")
        .and_then(|v| v.as_i64())
        .unwrap_or(0);
    let accounts = crate::modules::account::load_accounts();
    let total = accounts.len();
    let mut results: Vec<Value> = Vec::new();
    for mut acc in accounts {
        let exp = acc.get("expiresAt").and_then(|v| v.as_i64());
        let stale = keep_days <= 0
            || match exp {
                Some(e) => now_ms() >= e || e - now_ms() < keep_days * 24 * 3600 * 1000,
                None => true,
            };
        if !stale {
            continue;
        }
        if acc
            .get("refresh_token")
            .and_then(|v| v.as_str())
            .unwrap_or("")
            .is_empty()
        {
            acc["needs_relogin"] = json!(true);
            acc["needs_relogin_reason"] = json!("缺少 refresh token，无法保活，需重新登录");
            let _ = upsert_account(&acc);
            results.push(json!({
                "email": crate::modules::account::account_display_name(&acc),
                "status": "missing_rt",
            }));
            continue;
        }
        let fresh = refresh_account_token(acc).await;
        let failed = fresh.get("needs_relogin").and_then(|v| v.as_bool()) == Some(true);
        results.push(json!({
            "email": crate::modules::account::account_display_name(&fresh),
            "status": if failed { "failed" } else { "ok" },
            "error": if failed {
                fresh.get("needs_relogin_reason").and_then(|v| v.as_str()).map(|s| s.to_string())
            } else {
                None
            },
        }));
    }
    json!({"checked": total, "refreshed": results})
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn refresh_url_follows_account_variant() {
        // 旧账号（无档位字段）→ 国内版，与改造前逐字一致。
        assert_eq!(
            refresh_url(&json!({"uid": "u-1"})),
            format!(
                "{}/v2/plugin/auth/token/refresh",
                crate::modules::variant::WbVariant::Cn.api_endpoint()
            )
        );
        assert_eq!(
            refresh_url(&json!({"uid": "u-1", "access_token": "t"})),
            "https://www.workbuddy.cn/v2/plugin/auth/token/refresh"
        );
        // 国际版账号 → 国际版域名。
        assert_eq!(
            refresh_url(&json!({"uid": "u-2", "variant": "ai"})),
            format!(
                "{}/v2/plugin/auth/token/refresh",
                crate::modules::variant::WbVariant::Ai.api_endpoint()
            )
        );
        assert_ne!(
            refresh_url(&json!({"variant": "ai"})),
            refresh_url(&json!({"variant": "cn"}))
        );
    }

    /// AC11：刷新请求头必须带 `X-Auth-Refresh-Source: plugin`，两个档位都覆盖。
    ///
    /// 断言为 `Some("plugin")`：头被删掉时为 `None`，用例立即失败，不会被写成恒真。
    #[test]
    fn refresh_headers_always_declare_plugin_refresh_source() {
        let cases = [
            // 国内版：旧账号（无档位字段）与显式档位各一例。
            json!({"uid": "u-cn", "access_token": "at", "refresh_token": "rt"}),
            json!({"uid": "u-cn", "access_token": "at", "variant": "cn"}),
            // 国际版：D1 的失败现场。
            json!({"uid": "u-ai", "access_token": "at", "variant": "ai"}),
        ];
        for account in cases {
            let headers = refresh_headers(&account, "rt-value");
            assert_eq!(
                headers.get("X-Auth-Refresh-Source").map(String::as_str),
                Some("plugin"),
                "刷新请求头缺少 X-Auth-Refresh-Source: plugin（{account}）"
            );
            // 刷新会话头不能被这次改动挤掉。
            assert_eq!(
                headers.get("X-Refresh-Token").map(String::as_str),
                Some("rt-value")
            );
            // 刷新不带 platform 查询参数/头：官方刷新同样不带（research §2 已推翻旧假设）。
            assert!(!headers.contains_key("platform"));
        }
    }

    /// 锁键：uid 优先；uid 缺失回退 id；全缺给常量键（不会撞别人的 uid 桶）。
    #[test]
    fn refresh_lock_key_falls_back_to_id() {
        assert_eq!(
            refresh_lock_key(&json!({"uid": "u-1", "id": "id-1"})),
            "uid:u-1"
        );
        assert_eq!(
            refresh_lock_key(&json!({"id": "id-1"})),
            "id:id-1"
        );
        assert_eq!(
            refresh_lock_key(&json!({"uid": "  ", "id": "id-1"})),
            "id:id-1"
        );
        assert_eq!(refresh_lock_key(&json!({})), "unknown");
        // 两个不同账号不能落到同一把锁（除非 uid 都真的缺）
        assert_ne!(
            refresh_lock_key(&json!({"uid": "u-1"})),
            refresh_lock_key(&json!({"uid": "u-2"}))
        );
        assert_ne!(
            refresh_lock_key(&json!({"id": "id-1"})),
            refresh_lock_key(&json!({"id": "id-2"}))
        );
    }

    /// 锁内复查的「同一账号」判定：两边都缺 uid 时不能再算同一账号（旧实现
    /// `a.get("uid") == account.get("uid")` 在两边都为 None 时是 true → 串号）。
    #[test]
    fn same_refresh_target_does_not_merge_missing_uids() {
        // 同 uid → 同账号
        assert!(same_refresh_target(
            &json!({"uid": "u-1"}),
            &json!({"uid": "u-1"})
        ));
        // 不同 uid → 不同账号
        assert!(!same_refresh_target(
            &json!({"uid": "u-1"}),
            &json!({"uid": "u-2"})
        ));
        // 两边都没有 uid → **不能**判同一（旧实现会误判成同一 → 拿错号）
        assert!(!same_refresh_target(&json!({}), &json!({})));
        // 缺 uid 时回退按 id
        assert!(same_refresh_target(
            &json!({"id": "id-1"}),
            &json!({"id": "id-1"})
        ));
        assert!(!same_refresh_target(
            &json!({"id": "id-1"}),
            &json!({"id": "id-2"})
        ));
        // 一边有 uid 一边没有 → 回退比 id（不同 → false）
        assert!(!same_refresh_target(
            &json!({"uid": "u-1", "id": "id-1"}),
            &json!({"id": "id-2"})
        ));
    }
}
