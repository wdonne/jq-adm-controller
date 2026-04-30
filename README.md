# The jq Admission Controller

Kubernetes admission controlling comes down to transforming JSON. That is why this admission 
controller uses the [jq](https://jqlang.org) language. It relies on the
[jaq](https://github.com/01mf02/jaq) engine for this. With jq, you can keep your policies DRY, 
because you can write functions in jq itself.

The two kinds of policies are the `ValidatingPolicy` and the `MutatingPolicy`. The former 
expects a jq expression that yields a Boolean. The latter expects two expressions. One to match 
the applied resources and another to perform the transformation. When there are multiple 
mutating polices, they are all applied in an undefined order. The resulting difference is sent 
back to the Kubernetes API server.

The following is a trivial validating policy. It just checks if the field `namespace` is present 
in the `metadata` object.

```yaml
apiVersion: pincette.net/v1alpha1
kind: ValidatingPolicy
metadata:
  name: has-namespace
spec:
  expression: .request.object.metadata | has("namespace")
```

You can share jq functions by putting them in a `ConfigMap` and mounting that in the controller. 
Say you mount the following `ConfigMap` at the path `/jq/common.jq`. Then, it can be imported as 
`/jq/common`.

```yaml
apiVersion: v1
kind: ConfigMap
metadata:
  name: common
  namespace: jq-adm-controller
data:
  common.jq: |
    def has_element(array):
      . as $element | array | any(. == $element);
 
    def is_kind(kinds):
      .request.object.kind | has_element(kinds);

    def is_name(names):
      .request.object.metadata.name | has_element(names);

    def is_namespace(namespaces):
      .request.object.metadata.namespace | has_element(namespaces);

    def is_owned_by_kind(kinds):
      .request.object.metadata.ownerReferences | map(.kind) | map(has_element(kinds)) | any;

    def match_label(key; value):
      .request.object.metadata.labels[key] == value;
   
    def or_empty:
      if . == null then [] else . end;
    
    def for_all_containers(f):
      . + {
            spec: .spec + {
              containers: .spec.containers | or_empty | map(f),
              initContainers: .spec.initContainers | or_empty | map(f),
              ephemeralContainers: .spec.emphemeralContainers | or_empty | map(f)
            }
          };
```

The following mutating policy then injects the restricted pod security profile in pods, using 
some of the shared functions. It merges the required fields into the `securityContext` object. 
Existing fields are retained if they don't exist. Otherwise, they are overwritten.

```yaml
apiVersion: pincette.net/v1alpha1
kind: MutatingPolicy
metadata:
  name: inject-restricted
spec:
  matchExpression: |
    import "/jq/common" as co;
    
    co::is_kind(["Pod"]) and (co::match_label("app.kubernetes.io/name"; "falco") | not)
  transformExpression: |
    import "/jq/common" as co;
    
    def inject_restricted:
      . + {
            securityContext: .securityContext + {
              allowPrivilegeEscalation: false,
              capabilities: {
                drop: ["ALL"]
              },
              runAsNonRoot: true,
              seccompProfile: {
                type: "RuntimeDefault"
              }
            }
          };
    
    co::for_all_containers(inject_restricted)
```

This is a mutating policy that makes sure that limits and requests for non-CPU resources are made 
equal if only one of them is set.

```yaml
apiVersion: pincette.net/v1alpha1
kind: MutatingPolicy
metadata:
  name: set-non-cpu-limits
spec:
  matchExpression: |
    import "/jq/common" as co;
    
    co::is_kind(["Pod"])
  transformExpression: |
    import "/jq/common" as co;
    
    def set_non_cpu_limits:
      . + {
            resources: {
              requests: .resources.requests + {
                memory: .resources.requests.memory // .resources.limits.memory,
                "ephemeral-storage": .resources.requests["ephemeral-storage"] //
                  .resources.limits["ephemeral-storage"]
              } | with_entries(select(.value != null)),
              limits: .resources.limits + {
                memory: .resources.limits.memory // .resources.requests.memory,
                "ephemeral-storage": .resources.limits["ephemeral-storage"] //
                  .resources.requests["ephemeral-storage"]
              } | with_entries(select(.value != null))
            }
          };
    
    co::for_all_containers(set_non_cpu_limits)
```

Install the admission controller as follows:

```bash
helm repo add wdonne https://wdonne.github.io/helm
helm repo update
helm install jq-adm-controller wdonne/jq-adm-controller --namespace jq-adm-controller --create-namespace
```

This assumes [cert-manager](https://cert-manager.io) is present. It injects a CA-bundle in the 
webhook configurations and it generates a certificate for the endpoints.
