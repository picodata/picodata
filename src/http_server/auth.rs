use super::{as_admin, ApiError, ApiResult, ErrorResponse, HttpResponse, DEFAULT_TIMEOUT};
use crate::cas;
use crate::catalog::revoked_jwt::RevokedJwt;
use crate::schema::ADMIN_ID;
use crate::storage::{Catalog, SystemTable};
use crate::traft::Result;
use http::StatusCode;
use serde::{Deserialize, Serialize};
use std::time::Duration;
use tarantool::fiber;

const JWT_CLOCK_SKEW_SECONDS: i64 = 60;

#[derive(Debug, Serialize, Deserialize)]
struct JwtClaims {
    sub: String,
    typ: String,
    #[serde(alias = "roles", skip_serializing_if = "Option::is_none")]
    privileges: Option<Vec<String>>,
}

#[derive(Debug, Default, Serialize)]
pub(crate) struct TokenResponse {
    auth: String,
    refresh: String,
}

#[derive(Debug, Default, Clone)]
pub struct AuthContext {
    pub username: String,
    pub roles: Vec<String>,
}

#[derive(Debug, thiserror::Error)]
pub(crate) enum AuthError {
    #[error("{0}")]
    Inner(String),
    #[error("auth disabled")]
    Disabled,
    #[error("invalid authorization header")]
    InvalidHeader,
    #[error("invalid token type")]
    InvalidType,
    #[error("token has been revoked")]
    Revoked,
    #[error("invalid credentials")]
    InvalidCredentials,
    #[error("insufficient privileges")]
    InsufficientPrivileges,
    #[error("failed to encode jwt: {0}")]
    JWTEncoding(jwt_compact::CreationError),
    #[error("failed to decode jwt: {0}")]
    JWTParsing(jwt_compact::ParseError),
    #[error("invalid jwt: {0}")]
    JWTValidation(jwt_compact::ValidationError),
    #[error("failed to find user jwt: {0}")]
    UserLookup(String),
    #[error("failed to find privileges: {0}")]
    PrivilegesLookup(String),
}

impl AuthError {
    fn error_type(&self) -> String {
        String::from(match self {
            AuthError::Inner(..) => "error",
            AuthError::InvalidCredentials => "wrongCredentials",
            AuthError::JWTValidation(jwt_compact::ValidationError::Expired) => "sessionExpired",
            AuthError::Disabled => "authDisabled",
            _ => "authError",
        })
    }
    fn status_code(&self) -> StatusCode {
        match self {
            AuthError::Inner(_) => StatusCode::INTERNAL_SERVER_ERROR,
            AuthError::InsufficientPrivileges | AuthError::PrivilegesLookup(_) => {
                StatusCode::FORBIDDEN
            }
            _ => StatusCode::UNAUTHORIZED,
        }
    }

    fn error_msg(&self) -> String {
        self.to_string()
    }
}

impl tarantool::error::IntoBoxError for AuthError {
    fn error_code(&self) -> u32 {
        use picodata_plugin::error_code::ErrorCode;

        match self {
            AuthError::Inner(..) | AuthError::UserLookup(..) | AuthError::PrivilegesLookup(..) => {
                ErrorCode::Other as _
            }
            AuthError::JWTValidation(jwt_compact::ValidationError::Expired) => {
                ErrorCode::JwtExpired as _
            }
            _ => ErrorCode::JwtInvalid as _,
        }
    }
}

type AuthResult<T> = std::result::Result<T, AuthError>;

impl From<AuthError> for HttpResponse {
    fn from(value: AuthError) -> Self {
        let status = value.status_code();
        if status == StatusCode::INTERNAL_SERVER_ERROR {
            crate::tlog!(Error, "HTTP API authentication failed: {value}");
        }
        let body = ErrorResponse {
            error: value.error_type(),
            error_message: value.error_msg(),
        }
        .to_string();

        HttpResponse::to_json_response(status, body)
    }
}

fn get_jwt_secret() -> AuthResult<Option<jwt_compact::alg::Hs256Key>> {
    let node = crate::traft::node::global().map_err(|e| AuthError::Inner(e.to_string()))?;
    let secret = node.alter_system_parameters.borrow().jwt_secret.clone();

    // Given successful db connection, secret cannot technically be None at this point,
    // as it is set to empty string to disable auth instead of NULL
    if secret.is_empty() {
        return Ok(None);
    }

    let secret = jwt_compact::alg::Hs256Key::new(secret.as_bytes());

    Ok(Some(secret))
}

fn create_jwt_token(
    username: &str,
    token_type: &str,
    privileges: Option<Vec<String>>,
) -> AuthResult<String> {
    use jwt_compact::AlgorithmExt as _;

    let Some(secret_key) = get_jwt_secret()? else {
        return Err(AuthError::Disabled);
    };

    let time_options = jwt_compact::TimeOptions::default();

    let node = crate::traft::node::global().map_err(|e| AuthError::Inner(e.to_string()))?;
    let duration = match token_type {
        "auth" => node
            .alter_system_parameters
            .borrow()
            .jwt_auth_token_lifetime(),
        "refresh" => node
            .alter_system_parameters
            .borrow()
            .jwt_refresh_token_lifetime(),
        _ => return Err(AuthError::InvalidType),
    };
    let duration =
        chrono::Duration::from_std(duration).map_err(|e| AuthError::Inner(e.to_string()))?;

    // Our JWTs have no unique token ID (jti). Identical claims and signing key
    // produce identical tokens, so logins within the same second can share a
    // refresh token. Revoking it also revokes any identical token, including
    // one reissued by a login immediately after logout. This is intentional.
    let claims = JwtClaims {
        sub: username.to_string(),
        typ: token_type.to_string(),
        privileges,
    };

    let header = jwt_compact::Header::empty();
    let claims = jwt_compact::Claims::new(claims).set_duration(&time_options, duration);

    jwt_compact::alg::Hs256
        .token(&header, &claims, &secret_key)
        .map_err(AuthError::JWTEncoding)
}

fn bearer_token(auth_header: &str) -> AuthResult<&str> {
    auth_header
        .split_once(' ')
        .filter(|(scheme, _)| scheme.eq_ignore_ascii_case("Bearer"))
        .map(|(_, token)| token)
        .ok_or(AuthError::InvalidHeader)
}

fn get_jwt_claims(auth_header: &str) -> AuthResult<JwtClaims> {
    let Some(secret_key) = get_jwt_secret()? else {
        return Err(AuthError::Disabled);
    };

    let token = bearer_token(auth_header)?;

    decode_jwt_claims(token, &secret_key)
}

fn decode_jwt_claims(
    token: &str,
    secret_key: &jwt_compact::alg::Hs256Key,
) -> AuthResult<JwtClaims> {
    Ok(decode_jwt(token, secret_key)?.custom)
}

fn decode_jwt(
    token: &str,
    secret_key: &jwt_compact::alg::Hs256Key,
) -> AuthResult<jwt_compact::Claims<JwtClaims>> {
    use jwt_compact::AlgorithmExt as _;

    let time_options =
        jwt_compact::TimeOptions::from_leeway(chrono::Duration::seconds(JWT_CLOCK_SKEW_SECONDS));

    let validator = jwt_compact::alg::Hs256.validator(secret_key);

    let token = jwt_compact::UntrustedToken::new(&token).map_err(AuthError::JWTParsing)?;

    let token = validator
        .validate(&token)
        .map_err(AuthError::JWTValidation)?;

    let (_, claims) = token.into_parts();

    claims
        .validate_expiration(&time_options)
        .map_err(AuthError::JWTValidation)?;

    Ok(claims)
}

fn authenticate_user(username: &str, password: Option<&str>) -> AuthResult<Vec<String>> {
    if username.is_empty() {
        return Err(AuthError::InvalidCredentials);
    }

    let storage = Catalog::get();

    let user = storage
        .users
        .by_name(username)
        .map_err(|e| AuthError::UserLookup(e.to_string()))?
        .ok_or(AuthError::InvalidCredentials)?;

    let mut privileges = storage
        .privileges
        .by_grantee_id(user.id)
        .map_err(|e| AuthError::PrivilegesLookup(e.to_string()))?
        .map(|p| p.map(|p| p.privilege().as_str().to_string()))
        .collect::<Result<Vec<String>, _>>()
        .map_err(|e| AuthError::PrivilegesLookup(e.to_string()))?;

    // Other privileges are granted on specific objects and are useless in claims
    // without specifying those objects
    privileges.retain(|privilege| privilege == "login");

    if !privileges.contains(&"login".to_string()) {
        return Err(AuthError::InsufficientPrivileges);
    }

    if let Some(pwd) = password {
        crate::auth::authenticate_with_password(username, pwd)
            .map_err(|_| AuthError::InvalidCredentials)?;
    }

    Ok(privileges)
}

macro_rules! allow_disabled_auth {
    ($maybe_auth_disabled_error:expr, $fallback:expr) => {
        match $maybe_auth_disabled_error {
            Ok(tokens) => Ok(tokens),
            Err(e) => match e {
                AuthError::Disabled => Ok($fallback),
                _ => Err(e),
            },
        }
    };
}

pub(crate) fn http_api_login(username: String, password: String) -> AuthResult<TokenResponse> {
    allow_disabled_auth!(
        as_admin(|| {
            let privileges = authenticate_user(&username, Some(password.as_str()))?;

            Ok(TokenResponse {
                auth: create_jwt_token(&username, "auth", Some(privileges))?,
                refresh: create_jwt_token(&username, "refresh", None)?,
            })
        }),
        TokenResponse::default()
    )
}

pub(crate) fn http_api_refresh_session(auth_header: String) -> AuthResult<TokenResponse> {
    allow_disabled_auth!(
        as_admin(|| {
            let claims = get_jwt_claims(&auth_header)?;

            if claims.typ != "refresh" {
                return Err(AuthError::InvalidType);
            }

            // Observe completed logouts even when this request reaches a
            // follower which has not applied the revocation yet.
            let node = crate::traft::node::global()
                .map_err(|_| AuthError::Inner("failed to access revocations".into()))?;
            node.read_index(DEFAULT_TIMEOUT)
                .map_err(|_| AuthError::Inner("failed to read revocations".into()))?;

            let revocations_available = Catalog::get()
                .pico_table
                .get(RevokedJwt::TABLE_ID)
                .map_err(|_| AuthError::Inner("failed to access revocations".into()))?
                .is_some();

            if revocations_available
                && Catalog::get()
                    .revoked_jwt
                    .contains(bearer_token(&auth_header)?)
                    .map_err(|_| AuthError::Inner("failed to read revocations".into()))?
            {
                return Err(AuthError::Revoked);
            }

            let privileges = authenticate_user(&claims.sub, None)?;

            let auth_token = create_jwt_token(&claims.sub, "auth", Some(privileges))?;
            let refresh_token = create_jwt_token(&claims.sub, "refresh", None)?;

            Ok(TokenResponse {
                auth: auth_token,
                refresh: refresh_token,
            })
        }),
        TokenResponse::default()
    )
}

/// Reject auth tokens without revealing their validity. For other tokens, do
/// not reveal token validity through logout.
pub(crate) fn http_api_logout(auth_header: String) -> HttpResponse {
    let token = match bearer_token(&auth_header) {
        Ok("") => return AuthError::InvalidHeader.into(),
        Ok(token) => token,
        Err(e) => return e.into(),
    };

    // Check if this is auth token before validating lifetime or signature
    use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine as _};
    let unverified_claims = token
        .split('.')
        .nth(1)
        .and_then(|claims| URL_SAFE_NO_PAD.decode(claims).ok())
        .and_then(|claims| serde_json::from_slice::<serde_json::Value>(&claims).ok());
    if unverified_claims.is_some_and(|claims| claims["typ"] != "refresh") {
        return AuthError::InvalidType.into();
    }

    let result = as_admin(|| -> AuthResult<()> {
        let secret = get_jwt_secret()?.ok_or(AuthError::Disabled)?;
        let claims = decode_jwt(token, &secret)?;

        // Logout is a no-op until the rolling upgrade creates the table.
        if Catalog::get()
            .pico_table
            .get(RevokedJwt::TABLE_ID)
            .map_err(|_| AuthError::Inner("failed to access revocations".into()))?
            .is_none()
        {
            return Ok(());
        }

        // Expiration is required and checked by decode_jwt.
        let retain_until =
            claims.expiration.expect("validated expiration").timestamp() + JWT_CLOCK_SKEW_SECONDS;
        let deadline = fiber::clock().saturating_add(DEFAULT_TIMEOUT);
        let predicate = cas::Predicate::with_applied_index(vec![]);
        cas::apply_dml_with_retries(
            vec![RevokedJwt::dml_replace(&(token, retain_until))],
            predicate,
            ADMIN_ID,
            deadline,
        )
        .map_err(|_| AuthError::Inner("failed to persist JWT revocation".into()))
    });
    if let Err(e @ AuthError::Inner(_)) = result {
        // Storage errors may contain tuple keys, so never log their details.
        // but we can return it to user as he know his token anyway
        crate::tlog!(Warning, "failed to persist JWT revocation");
        return e.into();
    }

    HttpResponse::to_json_response(StatusCode::NO_CONTENT, String::new())
}

pub(crate) fn start_revoked_jwt_cleanup() {
    fiber::Builder::new()
        .name("revoked_jwt_cleanup")
        .func(|| loop {
            fiber::sleep(Duration::from_secs(1));
            let result = as_admin(|| -> Result<()> {
                let node = crate::traft::node::global()?;
                // A single cluster-wide worker, following Raft leadership.
                // During rolling upgrades the table or its cleanup index may
                // not exist yet.
                if !node.status().raft_state.is_leader()
                    || node.storage.pico_table.get(RevokedJwt::TABLE_ID)?.is_none()
                    || node
                        .storage
                        .revoked_jwt
                        .space
                        .index(RevokedJwt::RETAIN_UNTIL_INDEX_NAME)
                        .is_none()
                {
                    return Ok(());
                }
                let expired = node
                    .storage
                    .revoked_jwt
                    .expired(chrono::Utc::now().timestamp(), 128)?;
                if !expired.is_empty() {
                    let dmls = expired
                        .iter()
                        .map(|jwt| RevokedJwt::dml_delete(&(jwt,)))
                        .collect();
                    let deadline = fiber::clock().saturating_add(DEFAULT_TIMEOUT);
                    let predicate = cas::Predicate::with_applied_index(vec![]);
                    cas::apply_dml_with_retries(dmls, predicate, ADMIN_ID, deadline)?;
                }
                Ok(())
            });
            if result.is_err() {
                crate::tlog!(Warning, "failed to clean up revoked JWTs");
            }
        })
        .defer_non_joinable()
        .expect("starting JWT cleanup fiber should not fail");
}

fn validate_auth(auth_header: &str) -> AuthResult<AuthContext> {
    let ctx = validate_auth_claims(get_jwt_claims(auth_header)?)?;

    if !ctx.roles.contains(&"login".to_string()) {
        return Err(AuthError::InsufficientPrivileges);
    }

    Ok(ctx)
}

fn validate_auth_claims(claims: JwtClaims) -> AuthResult<AuthContext> {
    if claims.typ != "auth" {
        return Err(AuthError::InvalidType);
    }

    Ok(AuthContext {
        username: claims.sub,
        roles: claims.privileges.unwrap_or_default(),
    })
}

/// Validate a WebUI `auth` token (without the `Bearer ` prefix). Unlike the
/// WebUI API endpoints, doesn't require any privileges: checking them is up
/// to the caller. Returns `Ok(None)` when auth is disabled cluster-wide
/// (`jwt_secret` is empty).
pub(crate) fn validate_auth_token(token: &str) -> AuthResult<Option<AuthContext>> {
    let Some(secret_key) = get_jwt_secret()? else {
        return Ok(None);
    };

    validate_auth_claims(decode_jwt_claims(token, &secret_key)?).map(Some)
}

/// Resolve the caller's [`AuthContext`] from an `Authorization` header. When
/// auth is disabled cluster-wide, this succeeds with a default (fully
/// privileged) context
fn resolve_auth(auth_header: &str) -> AuthResult<AuthContext> {
    allow_disabled_auth!(validate_auth(auth_header), AuthContext::default())
}

pub(super) fn auth_middleware<F, T, E>(auth_header: String, handler: F) -> ApiResult<T>
where
    F: FnOnce() -> Result<T, E>,
    ApiError: From<E>,
{
    resolve_auth(&auth_header)?;
    Ok(handler()?)
}

/// A reusable, non-rejecting alternative to [`auth_middleware`].
///
/// Unlike `auth_middleware`, a missing or invalid `Authorization` header is
/// not treated as an error: the handler is still called, but with `None`
/// instead of `Some(AuthContext)`, so it is up to the handler to decide what
/// (if anything) an anonymous caller is allowed to see. When auth is disabled
/// cluster-wide, behavior matches `auth_middleware`: the handler is called
/// with a default (fully privileged) `AuthContext`.
#[cfg(feature = "webui")]
pub(super) fn auth_middleware_optional<F, T, E>(auth_header: String, handler: F) -> ApiResult<T>
where
    F: FnOnce(Option<AuthContext>) -> Result<T, E>,
    ApiError: From<E>,
{
    Ok(handler(resolve_auth(&auth_header).ok())?)
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct UiConfig {
    is_auth_enabled: bool,
}

pub(crate) fn http_api_config() -> AuthResult<UiConfig> {
    let is_auth_enabled = get_jwt_secret().is_ok_and(|secret| secret.is_some());

    Ok(UiConfig { is_auth_enabled })
}

#[cfg(test)]
mod tests {
    use super::*;
    use jwt_compact::AlgorithmExt as _;
    use jwt_compact::ValidationError;
    use picodata_plugin::error_code::ErrorCode;
    use tarantool::error::IntoBoxError as _;

    const SECRET: &[u8] = b"jwt-test-secret";

    fn secret_key() -> jwt_compact::alg::Hs256Key {
        jwt_compact::alg::Hs256Key::new(SECRET)
    }

    fn make_token(
        secret: &[u8],
        typ: &str,
        privileges: Option<Vec<String>>,
        lifetime: chrono::Duration,
    ) -> String {
        let claims = JwtClaims {
            sub: "jwt_user".into(),
            typ: typ.into(),
            privileges,
        };
        let claims = jwt_compact::Claims::new(claims)
            .set_duration(&jwt_compact::TimeOptions::default(), lifetime);

        jwt_compact::alg::Hs256
            .token(
                &jwt_compact::Header::empty(),
                &claims,
                &jwt_compact::alg::Hs256Key::new(secret),
            )
            .unwrap()
    }

    fn make_auth_token(privileges: Option<Vec<String>>) -> String {
        make_token(SECRET, "auth", privileges, chrono::Duration::hours(1))
    }

    fn validate(token: &str) -> AuthResult<AuthContext> {
        validate_auth_claims(decode_jwt_claims(token, &secret_key())?)
    }

    #[test]
    fn valid_auth_token() {
        let ctx = validate(&make_auth_token(None)).unwrap();
        assert_eq!(ctx.username, "jwt_user");
        assert_eq!(ctx.roles, Vec::<String>::new());
    }

    #[test]
    fn auth_token_serializes_privileges() {
        let token = make_auth_token(Some(vec!["login".into()]));
        let token = jwt_compact::UntrustedToken::new(&token).unwrap();
        let claims: jwt_compact::Claims<serde_json::Value> =
            token.deserialize_claims_unchecked().unwrap();
        assert_eq!(claims.custom["privileges"], serde_json::json!(["login"]));
        assert!(claims.custom.get("roles").is_none());
        assert_eq!(
            validate(&make_auth_token(Some(vec!["login".into()])))
                .unwrap()
                .roles,
            ["login"]
        );
    }

    #[test]
    fn legacy_roles_claim_is_accepted() {
        let claims = jwt_compact::Claims::new(serde_json::json!({
            "sub": "jwt_user",
            "typ": "auth",
            "roles": ["login"],
        }))
        .set_duration(
            &jwt_compact::TimeOptions::default(),
            chrono::Duration::hours(1),
        );
        let token = jwt_compact::alg::Hs256
            .token(&jwt_compact::Header::empty(), &claims, &secret_key())
            .unwrap();
        let ctx = validate(&token).unwrap();
        assert_eq!(ctx.username, "jwt_user");
        assert_eq!(ctx.roles, ["login"]);
    }

    #[test]
    fn refresh_token_is_rejected() {
        let token = make_token(SECRET, "refresh", None, chrono::Duration::hours(1));
        let err = validate(&token).unwrap_err();
        assert!(matches!(err, AuthError::InvalidType), "{err:?}");
        assert_eq!(err.error_code(), ErrorCode::JwtInvalid as u32);
    }

    #[test]
    fn expired_token_is_rejected() {
        // Way past the default leeway of the expiration check.
        let token = make_token(SECRET, "auth", None, chrono::Duration::hours(-1));
        let err = validate(&token).unwrap_err();
        assert!(
            matches!(err, AuthError::JWTValidation(ValidationError::Expired)),
            "{err:?}"
        );
        assert_eq!(err.error_code(), ErrorCode::JwtExpired as u32);
    }

    #[test]
    fn foreign_secret_is_rejected() {
        let token = make_token(b"another secret", "auth", None, chrono::Duration::hours(1));
        let err = validate(&token).unwrap_err();
        assert!(
            matches!(
                err,
                AuthError::JWTValidation(ValidationError::InvalidSignature)
            ),
            "{err:?}"
        );
        assert_eq!(err.error_code(), ErrorCode::JwtInvalid as u32);
    }
}
