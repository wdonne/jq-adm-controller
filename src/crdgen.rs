mod resource;

use kube::CustomResourceExt;
use resource::{MutatingPolicy, ValidatingPolicy};

fn main() {
    print!(
        "---\n{}---\n{}",
        serde_yaml::to_string(&ValidatingPolicy::crd()).unwrap(),
        serde_yaml::to_string(&MutatingPolicy::crd()).unwrap()
    )
}
