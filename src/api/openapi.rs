use utoipa::{
    Modify, OpenApi,
    openapi::security::{ApiKey, ApiKeyValue, SecurityScheme},
};

#[derive(OpenApi)]
#[openapi(
    info(
        title = "CronFerry API",
        description = "Manage distributed HTTP cron schedules and inspect execution history."
    ),
    tags(
        (name = "Jobs", description = "Manage schedules and trigger jobs manually"),
        (name = "Executions", description = "Inspect execution and attempt history"),
        (name = "Health", description = "Service health and readiness")
    ),
    modifiers(&ApiKeySecurity)
)]
pub(super) struct ApiDoc;

struct ApiKeySecurity;

impl Modify for ApiKeySecurity {
    fn modify(&self, openapi: &mut utoipa::openapi::OpenApi) {
        let components = openapi.components.get_or_insert_with(Default::default);

        components.add_security_scheme(
            "api_key",
            SecurityScheme::ApiKey(ApiKey::Header(ApiKeyValue::new("x-api-key"))),
        );
    }
}
