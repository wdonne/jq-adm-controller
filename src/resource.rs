use kube::CustomResource;
use kube_operator_util::status::{GetStatus, Status};
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

#[derive(CustomResource, Deserialize, Serialize, Clone, Debug, JsonSchema)]
#[kube(
    kind = "MutatingPolicy",
    group = "pincette.net",
    version = "v1alpha1",
    category = "controllers",
    shortname = "mps",
    printcolumn = r#"{"name":"Health", "type":"string", "jsonPath":".status.health.status"}"#,
    printcolumn = r#"{"name":"Phase", "type":"string", "jsonPath":".status.phase"}"#,
    printcolumn = r#"{"name":"Age", "type":"date", "jsonPath":".metadata.creationTimestamp"}"#
)]
#[kube(status = "Status")]
#[serde(rename_all = "camelCase")]
pub struct MutatingPolicySpec {
    pub match_expression: String,
    pub transform_expression: String,
}

#[derive(CustomResource, Deserialize, Serialize, Clone, Debug, JsonSchema)]
#[kube(
    kind = "ValidatingPolicy",
    group = "pincette.net",
    version = "v1alpha1",
    category = "controllers",
    shortname = "vps",
    printcolumn = r#"{"name":"Health", "type":"string", "jsonPath":".status.health.status"}"#,
    printcolumn = r#"{"name":"Phase", "type":"string", "jsonPath":".status.phase"}"#,
    printcolumn = r#"{"name":"Age", "type":"date", "jsonPath":".metadata.creationTimestamp"}"#
)]
#[kube(status = "Status")]
#[serde(rename_all = "camelCase")]
pub struct ValidatingPolicySpec {
    pub expression: String,
}

impl GetStatus for MutatingPolicy {
    fn status(&self) -> Option<&Status> {
        self.status.as_ref()
    }
}

impl GetStatus for ValidatingPolicy {
    fn status(&self) -> Option<&Status> {
        self.status.as_ref()
    }
}
