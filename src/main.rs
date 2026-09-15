mod error;
mod resource;

use crate::error::OperatorError::{BadRequest, Missing, NotBoolean, NotObject, Policy};
use crate::error::{OperatorError, watch_error};
use crate::resource::{MutatingPolicy, ValidatingPolicy};
use base64::Engine;
use base64::prelude::BASE64_STANDARD;
use futures::future::join5;
use futures::{StreamExt, TryStreamExt};
use generic_builders::immutable::Builder;
use immutable_json::api::Value;
use immutable_json::jaq::Filter;
use immutable_json::object::Object;
use immutable_json::patch::diff_object;
use immutable_json::pointer::JsonPointer;
use k8s_openapi::api::core::v1::ObjectReference;
use k8s_openapi::apimachinery::pkg::apis::meta::v1::ObjectMeta;
use kube::{Api, Client};
use kube_core::{Resource, ResourceExt};
use kube_operator_util::status::{Patchable, is_not_ready, patch_status};
use kube_operator_util::util::{
    GetObjectMeta, error_event, report_reconciliation, serial_controller, should_reconcile,
};
use kube_runtime::controller::Action;
use kube_runtime::events::{Recorder, Reporter};
use kube_runtime::watcher;
use kube_runtime::watcher::Event;
use log::{debug, error, info};
use rustls::crypto::ring::default_provider;
use salvo::conn::TcpListener;
use salvo::conn::rustls::{Keycert, RustlsConfig};
use salvo::force_https::ForceHttps;
use salvo::http::StatusCode;
use salvo::http::header::CONTENT_TYPE;
use salvo::http::mime::JSON;
use salvo::{Listener, Request, Response, Router, Server, Service, handler};
use serde::de::DeserializeOwned;
use std::collections::HashMap;
use std::fmt::Debug;
use std::fs;
use std::str::FromStr;
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Duration;
use take_until::TakeUntilExt;
use tokio::time::sleep;

const BACK_OFF: Duration = Duration::from_secs(5);
const CONTROLLER: &str = "jq-adm-controller";
const INTERVAL: Duration = Duration::from_secs(60);
const VERSION: &str = "1.0.3";

trait Named {
    fn name(&self) -> Result<String, OperatorError>;
}

struct Data<T, U> {
    api: Api<T>,
    compiled: Arc<Mutex<HashMap<String, U>>>,
    recorder: Recorder,
}

#[derive(Clone)]
struct MutatingCompiled {
    match_expression: Arc<Filter>,
    name: String,
    transform_expression: Arc<Filter>,
}

struct MutatingController {
    ctx: Arc<Data<MutatingPolicy, MutatingCompiled>>,
}

#[derive(Clone)]
struct ValidatingCompiled {
    expression: Arc<Filter>,
    name: String,
}

struct ValidatingController {
    ctx: Arc<Data<ValidatingPolicy, ValidatingCompiled>>,
}

impl From<&MutatingPolicy> for Result<MutatingCompiled, OperatorError> {
    fn from(value: &MutatingPolicy) -> Result<MutatingCompiled, OperatorError> {
        Ok(MutatingCompiled {
            name: value.name()?,
            transform_expression: Arc::new(Filter::compile(&value.spec.transform_expression)?),
            match_expression: Arc::new(Filter::compile(&value.spec.match_expression)?),
        })
    }
}

impl From<&ValidatingPolicy> for Result<ValidatingCompiled, OperatorError> {
    fn from(value: &ValidatingPolicy) -> Result<ValidatingCompiled, OperatorError> {
        Ok(ValidatingCompiled {
            name: value.name()?,
            expression: Arc::new(Filter::compile(&value.spec.expression)?),
        })
    }
}

impl GetObjectMeta for MutatingPolicy {
    fn object_meta(&self) -> &ObjectMeta {
        &self.metadata
    }
}

impl GetObjectMeta for ValidatingPolicy {
    fn object_meta(&self) -> &ObjectMeta {
        &self.metadata
    }
}

impl Named for MutatingPolicy {
    fn name(&self) -> Result<String, OperatorError> {
        name(&self.metadata)
    }
}

impl Named for ValidatingPolicy {
    fn name(&self) -> Result<String, OperatorError> {
        name(&self.metadata)
    }
}

impl<T, U> Data<T, U> {
    fn lock(&'_ self) -> Result<MutexGuard<'_, HashMap<String, U>>, OperatorError> {
        self.compiled.lock().map_err(|_| OperatorError::Lock())
    }
}

#[handler]
impl MutatingController {
    async fn handle(&self, req: &mut Request, resp: &mut Response) -> Result<(), OperatorError> {
        debug!("Mutate request: {:?}", req);
        let (body, uid, object) = extract_request(req).await?;
        let lock = self.ctx.lock()?;
        let matched: Vec<(Option<&MutatingCompiled>, Option<String>)> = lock
            .values()
            .map(|compiled| {
                match matches(&compiled.match_expression, &compiled.name, body.clone()) {
                    Ok(true) => (Some(compiled), None),
                    Ok(false) => (None, None),
                    Err(e) => (
                        None,
                        Some(format!(
                            "mutating policy {} match {}: {}",
                            compiled.name, body, e
                        )),
                    ),
                }
            })
            .take_until(|(_, error_message)| error_message.is_some())
            .collect();

        prepare_response(resp);

        if let Some(error_message) = matched
            .last()
            .and_then(|(_, error_message)| error_message.as_ref())
        {
            let response = admission_response(&uid, false, None, None, Some(error_message));
            debug!("Mutate response: {0}", response);
            error!("Mutation failed: {}", error_message);
            resp.write_body(response)?;
            Ok(())
        } else {
            Self::mutate_sequence(&uid, object, &matched, resp)
        }
    }

    fn mutate_sequence(
        uid: &str,
        object: Object,
        matched: &[(Option<&MutatingCompiled>, Option<String>)],
        resp: &mut Response,
    ) -> Result<(), OperatorError> {
        let (result, error_message) = matched.iter().flat_map(|(compiled, _)| compiled).fold(
            (Some(object.clone()), None),
            |(mutated, error), compiled| match &mutated {
                Some(m) => {
                    match mutate(&compiled.transform_expression, &compiled.name, m.clone()) {
                        Ok(v) => (Some(v), None),
                        Err(e) => (
                            None,
                            Some(format!(
                                "mutating policy {} transform {}: {}",
                                compiled.name, m, e
                            )),
                        ),
                    }
                }
                None => (None, error),
            },
        );

        let response = match (result, error_message) {
            (Some(mutated), None) => admission_response(
                uid,
                true,
                None,
                Some(&patch(&object.clone(), &mutated)),
                None,
            ),
            (None, Some(e)) => {
                error!("Mutation failed: {}", e);
                admission_response(uid, false, None, None, Some(&e))
            }
            _ => admission_response(uid, false, None, None, Some(&"unknown result".to_string())),
        };

        debug!("Mutate response: {0}", response);
        resp.write_body(response)?;

        Ok(())
    }
}

#[handler]
impl ValidatingController {
    async fn handle(&self, req: &mut Request, resp: &mut Response) -> Result<(), OperatorError> {
        debug!("Validate request: {:?}", req);
        let (body, uid, _) = extract_request(req).await?;
        let lock = self.ctx.lock()?;
        let (result, policy, error_message) = lock
            .values()
            .map(
                |compiled| match matches(&compiled.expression, &compiled.name, body.clone()) {
                    Ok(b) => (b, Some(&compiled.name), None),
                    Err(e) => (
                        false,
                        Some(&compiled.name),
                        Some(format!("validating policy {}: {}", compiled.name, e)),
                    ),
                },
            )
            .take_until(|(result, _, _)| !result)
            .last()
            .unwrap_or((true, None, None));

        prepare_response(resp);

        let response = admission_response(&uid, result, policy, None, error_message.as_ref());

        if let Some(e) = error_message {
            error!("Validation failed: {}", e);
        }

        debug!("Validate response: {0}", response);
        resp.write_body(response)?;
        Ok(())
    }
}

fn add_admission_status(obj: Object, code: i128, message: &str) -> Object {
    obj.add_object(
        "status",
        &Object::new()
            .add_integer("code", code)
            .add_string("message", message),
    )
}

fn admission_response(
    uid: &str,
    allowed: bool,
    policy: Option<&String>,
    patch: Option<&String>,
    error_message: Option<&String>,
) -> String {
    Object::new()
        .add_string("apiVersion", "admission.k8s.io/v1")
        .add_string("kind", "AdmissionReview")
        .add_object(
            "response",
            &Builder::new(
                Object::new()
                    .add_string("uid", uid)
                    .add_bool("allowed", allowed),
            )
            .update_if_some(
                |_| patch,
                |obj, p| {
                    obj.add_string("patchType", "JSONPatch")
                        .add_string("patch", p)
                },
            )
            .update_if(
                |_| !allowed && policy.is_some(),
                |obj| {
                    add_admission_status(
                        obj,
                        403,
                        ("Denied by policy ".to_string() + policy.unwrap_or(&"".to_string()))
                            .as_str(),
                    )
                },
            )
            .update_if_some(
                |_| error_message,
                |obj, msg| add_admission_status(obj, 500, msg),
            )
            .build(),
        )
        .to_string()
}

async fn body(req: &mut Request) -> Result<Object, OperatorError> {
    let body = String::from_utf8(Vec::<u8>::from(
        req.payload_with_max_size(512 * 1024).await?.clone(),
    ))?;
    debug!("Request body: {0}", body);
    Value::from_str(&body)?
        .as_object()
        .ok_or_else(|| BadRequest(body))
}

fn compiled<T, U>(obj: Arc<T>, ctx: Arc<Data<T, U>>) -> Result<bool, OperatorError>
where
    T: Named,
{
    Ok(ctx.lock()?.contains_key(&obj.name()?))
}

fn context<T, U>(client: Client, api: Api<T>) -> Arc<Data<T, U>> {
    Arc::new(Data::<T, U> {
        api,
        compiled: Arc::new(Mutex::new(HashMap::<String, U>::new())),
        recorder: Recorder::new(
            client.clone(),
            Reporter {
                controller: CONTROLLER.to_string(),
                instance: None,
            },
        ),
    })
}

fn error_policy<T, D>(_object: Arc<T>, _err: &OperatorError, _ctx: Arc<D>) -> Action {
    Action::requeue(Duration::from_secs(5))
}

async fn extract_request(req: &mut Request) -> Result<(Object, String, Object), OperatorError> {
    let body = body(req).await?;
    let object = JsonPointer::get_object("/request/object", &Value::Object(body.clone()))
        .ok_or_else(|| Missing("missing /request/object field".to_string()))?;
    let uid = JsonPointer::get_string("/request/uid", &Value::Object(body.clone()))
        .ok_or_else(|| Missing("missing /request/uid field".to_string()))?;
    Ok((body, uid, object))
}

#[tokio::main]
async fn main() -> Result<(), OperatorError> {
    env_logger::init();
    default_provider()
        .install_default()
        .expect("Failed to install rustls crypto provider");

    let client = Client::try_default().await?;
    let mutating = Api::<MutatingPolicy>::all(client.clone());
    let mutating_context = context(client.clone(), mutating.clone());
    let validating = Api::<ValidatingPolicy>::all(client.clone());
    let validating_context = context(client.clone(), validating.clone());

    info!("Version: {VERSION}");

    join5(
        serial_controller(&mutating)
            .run(reconcile, error_policy, mutating_context.clone())
            .for_each(|res| async { report_reconciliation(res) }),
        serial_controller(&validating)
            .run(reconcile, error_policy, validating_context.clone())
            .for_each(|res| async { report_reconciliation(res) }),
        watch_deletion(&mutating, mutating_context.compiled.clone()),
        watch_deletion(&validating, validating_context.compiled.clone()),
        serve(
            4443,
            mutating_context.clone(),
            validating_context.clone(),
            Keycert::new()
                .cert(fs::read("/certs/tls.crt")?)
                .key(fs::read("/certs/tls.key")?),
        ),
    )
    .await;

    Ok(())
}

fn matches(expression: &Filter, policy: &str, value: Object) -> Result<bool, OperatorError> {
    Some(
        expression
            .run(&Value::Object(value))
            .map_err(|e| Policy(policy.to_string(), e.to_string()))?,
    )
    .and_then(|v| match v {
        Value::Bool(b) => Some(b),
        _ => None,
    })
    .ok_or_else(|| NotBoolean(policy.to_string()))
}

fn mutate(expression: &Filter, policy: &str, value: Object) -> Result<Object, OperatorError> {
    match expression.run(&Value::Object(value))? {
        Value::Object(o) => Some(o),
        _ => None,
    }
    .ok_or_else(|| NotObject(policy.to_string()))
}

fn name(metadata: &ObjectMeta) -> Result<String, OperatorError> {
    metadata.name.clone().ok_or_else(|| OperatorError::Metadata)
}

fn patch(source: &Object, target: &Object) -> String {
    let patch = diff_object(source, target);

    debug!("Patch source: {0}", source);
    debug!("Patch target: {0}", target);
    debug!("Patch: {0}", patch);
    BASE64_STANDARD.encode(patch.to_string())
}

fn prepare_response(resp: &mut Response) {
    resp.status_code(StatusCode::OK)
        .headers_mut()
        .insert(CONTENT_TYPE, JSON.as_str().parse().unwrap());
}

async fn reconcile<T, U>(obj: Arc<T>, ctx: Arc<Data<T, U>>) -> Result<Action, OperatorError>
where
    T: GetObjectMeta + Patchable + Named + Resource<DynamicType = ()>,
    std::result::Result<U, OperatorError>: for<'a> From<&'a T>,
{
    if is_not_ready(obj.status()) {
        sleep(BACK_OFF).await;
    }

    if should_reconcile(obj.as_ref(), CONTROLLER) || !compiled(obj.clone(), ctx.clone())? {
        reconciliation_result(
            obj.clone(),
            &*ctx,
            reconcile_action(obj.clone(), &ctx).await,
            &obj.object_ref(&()),
        )
        .await
    } else {
        Ok(Action::requeue(INTERVAL))
    }
}

async fn reconcile_action<T, U>(obj: Arc<T>, ctx: &Data<T, U>) -> Result<Action, OperatorError>
where
    T: Named,
    std::result::Result<U, OperatorError>: for<'a> From<&'a T>,
{
    ctx.lock()?
        .insert(obj.name()?, Result::<U, OperatorError>::from(obj.as_ref())?);
    Ok(Action::requeue(INTERVAL))
}

async fn reconciliation_result<T, U>(
    obj: Arc<T>,
    ctx: &Data<T, U>,
    result: Result<Action, OperatorError>,
    obj_ref: &ObjectReference,
) -> Result<Action, OperatorError>
where
    T: Patchable,
{
    match result {
        Err(e) => {
            patch_status(&ctx.api, &obj, Some(&e.to_string()), CONTROLLER).await?;
            ctx.recorder
                .publish(&error_event(&e.to_string(), "update"), obj_ref)
                .await?;
            Err(e)
        }
        Ok(r) => {
            patch_status(&ctx.api, &obj, None, CONTROLLER).await?;
            Ok(r)
        }
    }
}

async fn serve(
    port: u16,
    mutating_context: Arc<Data<MutatingPolicy, MutatingCompiled>>,
    validating_context: Arc<Data<ValidatingPolicy, ValidatingCompiled>>,
    keycert: Keycert,
) {
    Server::new(
        TcpListener::new("0.0.0.0:".to_owned() + &port.to_string())
            .rustls(RustlsConfig::new(Some(keycert)))
            .bind()
            .await,
    )
    .serve(
        Service::new(
            Router::new()
                .push(Router::with_path("mutate").post(MutatingController {
                    ctx: mutating_context.clone(),
                }))
                .push(Router::with_path("validate").post(ValidatingController {
                    ctx: validating_context.clone(),
                })),
        )
        .hoop(ForceHttps::new().https_port(port)),
    )
    .await
}

async fn watch_deletion<T, U>(api: &Api<T>, compiled: Arc<Mutex<HashMap<String, U>>>)
where
    T: Clone + DeserializeOwned + Debug + ResourceExt + Named + Send + 'static,
{
    watcher(api.clone(), watcher::Config::default())
        .try_for_each(|e| async {
            if let Event::Delete(p) = e {
                let name = p.name()?;
                compiled
                    .lock()
                    .map_err(|err| watch_error(&err.to_string()))?
                    .remove(&name);
                info!("Deleted policy {0}", name);
            }
            Ok(())
        })
        .await
        .expect("Deletion watcher failed");
}
