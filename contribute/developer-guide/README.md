## Steps to Bootstrap a Chaos Experiment

The artifacts associated with a chaos-experiment are summarized below: 

- Submitted in the litmuschaos/litmus-go repository, under the experiments/*chaos-category*/*experiment-name* folder 

  - Experiment business logic in golang. May involve creating new or reusing an existing chaoslib 
  - Experiment test deployment manifest that is used for verification purposes
  - Experiment RBAC (holds experiment-specific ServiceAccount, Role and RoleBinding)

  Example: [pod delete experiment in litmus-go](../../experiments/generic/pod-delete/)

- Submitted in litmuschaos/chaos-charts repository, under the *chaos-category* folder

  - Experiment custom resource (CR) (holds experiment-specific chaos parameters & experiment entrypoint)
  - Experiment ChartServiceVersion (holds experiment metadata that will be rendered on [charthub](https://hub.litmuschaos.io/))
  - Experiment RBAC (holds experiment-specific ServiceAccount, Role and RoleBinding)
  - Experiment Engine (holds experiment-specific chaosengine)

  Example: [pod delete experiment in chaos-charts](https://github.com/litmuschaos/chaos-charts/tree/master/charts/generic/pod-delete)

The *generate_experiment.go* script is a simple way to bootstrap your experiment, and helps create the aforementioned artifacts in the appropriate directory (i.e., as per the chaos-category) based on an attributes file provided as input by the chart-developer. The scaffolded files consist of placeholders which can then be filled as desired.  

### Pre-Requisites

- Go 1.22 or newer must be installed (see [`go.mod`](../../go.mod)). Go modules
  handle dependencies; a configured `GOPATH` is not required.

### Steps to Generate Experiment Manifests

- From the ACE monorepo root, navigate to the SDK directory:

  ```sh
  cd litmus-go/contribute/developer-guide
  ```

- Build litmus-sdk

  ```sh
  go build -o ./litmus-sdk ./bin/main.go
  ```

- Populate `attributes.yaml` with details of the chaos experiment (or chart).
  Use [`attributes.yaml.sample`](attributes.yaml.sample) as reference.

  As an example, let us consider an experiment to kill one of the replicas of a nginx deployment. The attributes.yaml can be constructed like this: 
  
  ```yaml
  ---
  name: "sample-exec-chaos"
  version: "0.1.0"
  category: "sample-category"
  repository: "https://github.com/AgentCert/litmus-go/tree/stable_it_bench/experiments/sample-category/sample-exec-chaos"
  community: "https://kubernetes.slack.com/messages/CNXNB0ZTN"
  description: "it execs inside target pods to run the chaos inject commands, waits for the chaos duration and reverts the chaos"
  keywords:
    - "pods"
    - "kubernetes"
    - "sample-category"
    - "exec"
  platforms:
    - Minikube
  scope: "Namespaced"
  auxiliaryappcheck: false
  permissions:
    - apigroups:
        - ""
        - "batch"
        - "apps"
        - "litmuschaos.io"
      resources:
        - "jobs"
        - "pods"
        - "pods/log"
        - "events"
        - "deployments"
        - "replicasets"
        - "pods/exec"
        - "chaosengines"
        - "chaosexperiments"
        - "chaosresults"
      verbs:
        - "create"
        - "list"
        - "get"
        - "patch"
        - "update"
        - "delete"
        - "deletecollection"
  maturity: "alpha"
  maintainers:
    - name: "ispeakc0de"
      email: "shubham@chaosnative.com" 
  provider:
    name: "ChaosNative"
  minkubernetesversion: "1.12.0"
  references:
    - name: Documentation
      url: "https://docs.litmuschaos.io/docs/getstarted/"

  ```

- Generate both the Go experiment and chart manifests for the example:

  ```sh
  ./litmus-sdk generate experiment -f=attributes.yaml -t=exec
  ./litmus-sdk generate chart -f=attributes.yaml -t=all
  ```

  The `experiment` command accepts `-t=exec` (default), `helper`, `aws`,
  `vmware`, `azure`, or `gcp`. The `chart` command accepts `-t=all` (default),
  `category`, or `experiment`. Both commands require `-f` with the path to the
  attributes file.

  The files are generated relative to the `litmus-go` root, not the filesystem
  root:

  ```text
  experiments/sample-category/sample-exec-chaos/
  ├── experiment/sample-exec-chaos.go
  ├── test/test.yml
  └── charts/                  # created by the chart command
      ├── experiment.yaml
      ├── engine.yaml
      ├── rbac.yaml
      ├── sample-exec-chaos.chartserviceversion.yaml
      ├── sample-category.chartserviceversion.yaml
      ├── sample-category.package.yaml
      └── icons/
  chaoslib/litmus/sample-exec-chaos/lib/sample-exec-chaos.go
  pkg/sample-category/sample-exec-chaos/{environment,types}/
  ```

  The `chart` command writes its manifests under the generated experiment's
  `charts/` directory. Review and move the chart files to the appropriate
  [`chaos-charts`](../../../chaos-charts/) location when submitting them.
 

- Proceed with construction of business logic, by making the appropriate modifications listed below
  to achieve the desired effect: 

  - Pre-Chaos Checks: Additional experiment-specific checks to run before chaos. Checks should be
    added at the `@TODO: user PRE-CHAOS-CHECK` marker in the
    `experiments/<category>/<name>/experiment/<name>.go` file

  - Inject Chaos: The heart of your experiment, actually enact the choas. By default, the generated
    code will call out to the generated library. However, if your experiment simply makes use of
    exising libraries, modify the chaos injection at the `@TODO: user INVOKE-CHAOSLIB` marker in the
    `experiments/<category>/<name>/experiment/<name>.go` file

    - Library Modifications: This is where the low level chaos execution code should live. Populate
      the `runChaos`, `experimentExecution`, and `injectChaos` functions as appropriate in the 
      `chaoslib/litmus/<name>/lib/<name>.go` file.

  - Post-Chaos Checks: Additional experiment-specific checks to run after achos. Checks should be
    added at the `@TODO: user POST-CHAOS-CHECK` marker in the 
    `experiments/<category>/<name>/experiment/<name>.go` file

- Create an experiment README explaining, briefly, the *what*, *why* & *how* of the experiment to aid users of this experiment. This README
  should live at `experiments/<category>/<name>/README.md`

### Steps to Test Experiment 

We can use [Okteto](https://github.com/okteto/okteto) to help us in performing the dev-tests for experiment created. 
Follow the steps provided below to setup okteto & test the experiment execution. 

- Install the Okteto CLI 

  ```
  curl https://get.okteto.com -sSfL | sh
  ```

- (Optional) Create a sample nginx deployment that can be used as the application under test (AUT).

  ```
  kubectl create deployment nginx --image=nginx
  ```

- From the `litmus-go` root, apply the RBAC generated by the `chart` command.
  The template creates its ServiceAccount and Role in the `default` namespace;
  update those namespaces if you test elsewhere.

  ```sh
  kubectl apply -f experiments/sample-category/sample-exec-chaos/charts/rbac.yaml
  ```

- Set the application and chaos environment variables in the generated `test/test.yml`.
  Its `serviceAccountName` must match the ServiceAccount in `charts/rbac.yaml`.
  Add any needed ConfigMaps or volumes, then create the test deployment:

  ```sh
  kubectl apply -f experiments/sample-category/sample-exec-chaos/test/test.yml
  ```

- From the `litmus-go` root, launch the Okteto development environment.
  This should take you to the bash prompt on the dev container into which the content of the litmus-go repo is loaded. 

  ```sh
  okteto up
  ```

  This dev container inherits the env, serviceaccount & other properties specified on the test deployment & is now suitable for 
  running the experiment.

- Execute the experiment against the sample app chosen & verify the steps via logs printed on the console.

  ```sh
  go run ./bin/experiment -name <experiment-name>
  ```

- In parallel, observe the experiment execution via the changes to the pod/node state

  ```
  watch -n 1 kubectl get pods,nodes
  ```

- If there are necessary changes to the code based on the run, make them via your favourite IDE. 
  These changes are automatically reflected on the dev container. Re-run the experiment to confirm changes. 

- Once the experiment code is validated, stop/remove the development environment 


  ```sh
  okteto down
  ```

- (Optional) Once the experiment has been validated using the above step, it can also be tested against the standard Litmus chaos 
  flow. This involves: 

  - Creating a custom image built with the code validated by the previous steps
  - Launching the Chaos-Operator
  - Modifying the ChaosExperiment manifest (experiment.yaml) with right defaults (env & other attributes, as applicable) & creating 
    this CR on the cluster (pointing the `.spec.definition.image` to the custom one just built)
  - Modifying the ChaosEngine manifest (engine.yaml) with right app details, run properties & creating this CR to launch the chaos pods
  - Verifying the experiment status via ChaosResult 

  Refer [litmus docs](https://docs.litmuschaos.io/docs/getstarted/) for more details on performing each step in this procedure.

### Submit the experiment and chart together

In ACE, the Go implementation lives in the `litmus-go` submodule and the
published fault definition lives in the `chaos-charts` submodule. Submit the
implementation, test manifest, and README in `litmus-go`; submit the
ChaosExperiment, ChaosEngine, RBAC, and chart metadata in `chaos-charts`.
Update the ACE monorepo's submodule revisions after both changes are available.
