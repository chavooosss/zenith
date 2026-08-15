//! Enterprise RBAC — Rol tabanlı erişim kontrolü.
//!
//! Üç yerleşik rol: Admin, Operator, Viewer.
//! JWT token'daki `scope` alanına bakarak yetki kontrolü yapar.

use serde::{Deserialize, Serialize};

/// Kullanıcı rolü.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Role {
    /// Sadece okuma yetkisi.
    Viewer,
    /// Okuma + yazma (task, KV).
    Operator,
    /// Tam yetki (shutdown, audit, cluster yönetimi).
    Admin,
}

impl Role {
    /// Scope string'den rol çıkar.
    #[must_use]
    pub fn from_scope(scope: &str) -> Self {
        match scope.to_lowercase().as_str() {
            "admin" => Self::Admin,
            "operator" | "op" => Self::Operator,
            "viewer" | "view" | "read" | "readonly" => Self::Viewer,
            _ => Self::Viewer,
        }
    }

    /// Bu rol verilen izne sahip mi?
    #[must_use]
    pub fn has_permission(&self, perm: Permission) -> bool {
        match perm {
            // Herkes okuyabilir.
            Permission::Read => true,
            // Operator ve admin yazabilir.
            Permission::Write => matches!(self, Self::Operator | Self::Admin),
            // Sadece admin yönetebilir.
            Permission::Manage => matches!(self, Self::Admin),
        }
    }

    /// Rol adı.
    #[must_use]
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Viewer => "viewer",
            Self::Operator => "operator",
            Self::Admin => "admin",
        }
    }
}

impl std::fmt::Display for Role {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}

/// İzin seviyesi.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Permission {
    /// Okuma: health, metrics, cluster durum, KV get, task list.
    Read,
    /// Yazma: task submit, KV put/delete.
    Write,
    /// Yönetim: shutdown, audit, cluster join/leave.
    Manage,
}

impl Permission {
    /// HTTP method + path'ten gerekli izni belirle.
    #[must_use]
    pub fn required_for(method: &str, path: &str) -> Self {
        // Public endpoint'ler (auth bile gerektirmez).
        if path == "/health" || path == "/metrics" || path == "/dashboard" {
            return Self::Read;
        }

        // Admin-only endpoint'ler.
        //
        // `/v1/auth/token` bu listede olmak ZORUNDA: token üretimi yetki
        // dağıtmaktır. Eskiden aşağıdaki genel POST kuralına düşüyordu ve
        // `Write` sayılıyordu; operator de `Write` yetkisine sahip olduğu için
        // kendine admin token üretebiliyordu (issue #19). Handler ayrıca
        // yükseltmeyi engelliyor — burası ilk savunma hattı.
        if path.starts_with("/v1/audit")
            || path.starts_with("/v1/shutdown")
            || path.starts_with("/v1/auth/token")
            || path.starts_with("/v1/cluster/join")
            || path.starts_with("/v1/cluster/leave")
        {
            return Self::Manage;
        }

        // Yazma gerektiren endpoint'ler.
        match method.to_uppercase().as_str() {
            "POST" | "PUT" | "DELETE" | "PATCH" => Self::Write,
            _ => Self::Read,
        }
    }
}

/// JWT scope listesinden en yüksek rolü çıkar.
#[must_use]
pub fn highest_role(scopes: &[String]) -> Role {
    scopes
        .iter()
        .map(|s| Role::from_scope(s))
        .max()
        .unwrap_or(Role::Viewer)
}

/// Erişim kontrolü — rol bu endpoint'e erişebilir mi?
#[must_use]
pub fn check_access(role: Role, method: &str, path: &str) -> AccessResult {
    let required = Permission::required_for(method, path);
    if role.has_permission(required) {
        AccessResult::Allowed
    } else {
        AccessResult::Denied {
            role,
            required,
            endpoint: format!("{} {}", method, path),
        }
    }
}

/// Erişim kontrolü sonucu.
#[derive(Debug, Clone)]
pub enum AccessResult {
    /// Erişim izni verildi.
    Allowed,
    /// Erişim reddedildi.
    Denied {
        role: Role,
        required: Permission,
        endpoint: String,
    },
}

impl AccessResult {
    #[must_use]
    pub fn is_allowed(&self) -> bool {
        matches!(self, Self::Allowed)
    }

    #[must_use]
    pub fn is_denied(&self) -> bool {
        matches!(self, Self::Denied { .. })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn role_from_scope() {
        assert_eq!(Role::from_scope("admin"), Role::Admin);
        assert_eq!(Role::from_scope("ADMIN"), Role::Admin);
        assert_eq!(Role::from_scope("operator"), Role::Operator);
        assert_eq!(Role::from_scope("op"), Role::Operator);
        assert_eq!(Role::from_scope("viewer"), Role::Viewer);
        assert_eq!(Role::from_scope("read"), Role::Viewer);
        assert_eq!(Role::from_scope("unknown"), Role::Viewer);
    }

    #[test]
    fn admin_has_all_permissions() {
        assert!(Role::Admin.has_permission(Permission::Read));
        assert!(Role::Admin.has_permission(Permission::Write));
        assert!(Role::Admin.has_permission(Permission::Manage));
    }

    #[test]
    fn operator_has_read_write() {
        assert!(Role::Operator.has_permission(Permission::Read));
        assert!(Role::Operator.has_permission(Permission::Write));
        assert!(!Role::Operator.has_permission(Permission::Manage));
    }

    #[test]
    fn viewer_has_read_only() {
        assert!(Role::Viewer.has_permission(Permission::Read));
        assert!(!Role::Viewer.has_permission(Permission::Write));
        assert!(!Role::Viewer.has_permission(Permission::Manage));
    }

    #[test]
    fn permission_required_for_endpoint() {
        assert_eq!(Permission::required_for("GET", "/health"), Permission::Read);
        assert_eq!(
            Permission::required_for("GET", "/v1/cluster"),
            Permission::Read
        );
        assert_eq!(
            Permission::required_for("POST", "/v1/tasks"),
            Permission::Write
        );
        assert_eq!(
            Permission::required_for("PUT", "/v1/kv/test"),
            Permission::Write
        );
        assert_eq!(
            Permission::required_for("DELETE", "/v1/kv/x"),
            Permission::Write
        );
        assert_eq!(
            Permission::required_for("GET", "/v1/audit"),
            Permission::Manage
        );
        assert_eq!(
            Permission::required_for("POST", "/v1/shutdown"),
            Permission::Manage
        );
        assert_eq!(
            Permission::required_for("POST", "/v1/cluster/join"),
            Permission::Manage
        );
    }

    #[test]
    fn check_access_admin_allowed_everywhere() {
        assert!(check_access(Role::Admin, "POST", "/v1/shutdown").is_allowed());
        assert!(check_access(Role::Admin, "GET", "/v1/audit").is_allowed());
        assert!(check_access(Role::Admin, "POST", "/v1/tasks").is_allowed());
    }

    #[test]
    fn check_access_operator_denied_manage() {
        assert!(check_access(Role::Operator, "POST", "/v1/tasks").is_allowed());
        assert!(check_access(Role::Operator, "PUT", "/v1/kv/x").is_allowed());
        assert!(check_access(Role::Operator, "GET", "/v1/audit").is_denied());
        assert!(check_access(Role::Operator, "POST", "/v1/shutdown").is_denied());
    }

    #[test]
    fn check_access_viewer_denied_write() {
        assert!(check_access(Role::Viewer, "GET", "/v1/cluster").is_allowed());
        assert!(check_access(Role::Viewer, "GET", "/health").is_allowed());
        assert!(check_access(Role::Viewer, "POST", "/v1/tasks").is_denied());
        assert!(check_access(Role::Viewer, "PUT", "/v1/kv/x").is_denied());
        assert!(check_access(Role::Viewer, "GET", "/v1/audit").is_denied());
    }

    #[test]
    fn highest_role_picks_max() {
        let scopes = vec!["viewer".into(), "operator".into()];
        assert_eq!(highest_role(&scopes), Role::Operator);

        let scopes = vec!["admin".into()];
        assert_eq!(highest_role(&scopes), Role::Admin);

        let scopes: Vec<String> = vec![];
        assert_eq!(highest_role(&scopes), Role::Viewer);
    }
}
