# smart-cache-operator
A Kubernetes operator that orchestrates data prefetching for Cubbit Smart Cache, ensuring data is warmed up and available at the edge before dependent Pods are scheduled.

## Description
The Smart Cache Operator integrates Cubbit Smart Cache natively into the Kubernetes scheduling lifecycle. It watches for Pods with specific `cubbit.cache/prefetch` annotations and interacts with the Smart Cache HTTP API to trigger data prefetch jobs. 

The operator supports two operational modes:
* **Async Mode:** The operator triggers the prefetch job and allows the Pod to schedule and start immediately.
* **Sync Mode:** The operator uses a Mutating Webhook to inject a Pod `SchedulingGate` (`cubbit.cache/warming`) at creation. The controller then polls the Smart Cache API asynchronously (every 5 seconds). Once all prefetch jobs report a `completed` or `failed` state, the operator removes the scheduling gate, unblocking the Pod so the Kubernetes scheduler can place it on a node. 

Because it leverages native `SchedulingGates`, this operator is **100% compatible with Liqo**. Pods in sync mode are cleanly paused before Liqo's virtual kubelet intercepts them, allowing you to pre-warm remote caches before offloading edge workloads.

### Usage Example
To use the operator, add the required annotations to your Pod spec:

```yaml
metadata:
  annotations:
    cubbit.cache/mode: "sync" # or "async"
    cubbit.cache/prefetch: |
      [
        {
          "bucket": "my-dataset-bucket",
          "prefix": "models/v2/",
          "access_key_id": "YOUR_ACCESS_KEY",
          "secret_access_key": "YOUR_SECRET_KEY",
          "grace_period": "1h"
        }
      ]
```

## Getting Started

### Prerequisites
- go version v1.24.6+
- docker version 17.03+.
- kubectl version v1.11.3+.
- Access to a Kubernetes v1.11.3+ cluster.

### To Deploy on the cluster
**Build and push your image to the location specified by `IMG`:**

```sh
make docker-build docker-push IMG=<some-registry>/smart-cache-operator:tag
```

**NOTE:** This image ought to be published in the personal registry you specified.
And it is required to have access to pull the image from the working environment.
Make sure you have the proper permission to the registry if the above commands don’t work.

**Install the CRDs into the cluster:**

```sh
make install
```

**Deploy the Manager to the cluster with the image specified by `IMG`:**

```sh
make deploy IMG=<some-registry>/smart-cache-operator:tag
```

> **NOTE**: If you encounter RBAC errors, you may need to grant yourself cluster-admin
privileges or be logged in as admin.

**Configure the Smart Cache API Endpoint:**
The operator requires the `SMART_CACHE_API_ENDPOINT` environment variable to know where to send the prefetch requests. Inject it into the running deployment using the following command:

```sh
kubectl set env deployment/smart-cache-operator-controller-manager -n smart-cache-operator-system SMART_CACHE_API_ENDPOINT="http://<your-smart-cache-ip>:<port>"
```

**Create instances of your solution**
You can apply the samples (examples) from the config/sample:

```sh
kubectl apply -k config/samples/
```

>**NOTE**: Ensure that the samples has default values to test it out.

### To Uninstall
**Delete the instances (CRs) from the cluster:**

```sh
kubectl delete -k config/samples/
```

**Delete the APIs(CRDs) from the cluster:**

```sh
make uninstall
```

**UnDeploy the controller from the cluster:**

```sh
make undeploy
```

## Project Distribution

Following the options to release and provide this solution to the users.

### By providing a bundle with all YAML files

1. Build the installer for the image built and published in the registry:

```sh
make build-installer IMG=<some-registry>/smart-cache-operator:tag
```

**NOTE:** The makefile target mentioned above generates an 'install.yaml'
file in the dist directory. This file contains all the resources built
with Kustomize, which are necessary to install this project without its
dependencies.

2. Using the installer

Users can just run 'kubectl apply -f <URL for YAML BUNDLE>' to install
the project, i.e.:

```sh
kubectl apply -f https://raw.githubusercontent.com/<org>/smart-cache-operator/<tag or branch>/dist/install.yaml
```

### By providing a Helm Chart

1. Build the chart using the optional helm plugin

```sh
kubebuilder edit --plugins=helm/v2-alpha
```

2. See that a chart was generated under 'dist/chart', and users
can obtain this solution from there.

**NOTE:** If you change the project, you need to update the Helm Chart
using the same command above to sync the latest changes. Furthermore,
if you create webhooks, you need to use the above command with
the '--force' flag and manually ensure that any custom configuration
previously added to 'dist/chart/values.yaml' or 'dist/chart/manager/manager.yaml'
is manually re-applied afterwards.

## Contributing
// TODO(user): Add detailed information on how you would like others to contribute to this project

**NOTE:** Run `make help` for more information on all potential `make` targets

More information can be found via the [Kubebuilder Documentation](https://book.kubebuilder.io/introduction.html)

## License

Copyright 2026.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.

