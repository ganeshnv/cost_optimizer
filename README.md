# Kubernetes Cost Optimizer

A read-only Python analyzer for Kubernetes worker-node cost and capacity optimization using OCI APIs, Kubernetes metrics, HPA configuration, and OCI Generative AI.


## What it does


The analyzer combines four evidence sources:


1. **Kubernetes / current context**

   - Discovers the active Kubernetes cluster and worker nodes.

   - Collects pod CPU/memory request vs. current usage.

   - Collects HPA min/max/current replica information.


2. **OCI Compute**

   - Maps worker nodes to OCI instance OCIDs.

   - Retrieves instance state, shape, and creation time.


3. **OCI Usage API**

   - Calculates worker-node cost for the requested lookback period.

   - Runs cost lookups concurrently.

   - Separates reported cost from `COST DATA NOT FOUND` cases.

   - Keeps checkpoints isolated by Kubernetes context, cluster, and lookback period.


4. **OCI Generative AI**

   - Receives the collected cluster, node, pod, HPA, and cost evidence.

   - Produces an ordered cost-optimization roadmap and affected resources.


## Requirements


- Python 3.10+

- OCI Python SDK

- `kubectl`

- Access to the target Kubernetes cluster

- An OCI CLI/Python SDK configuration under `~/.oci/`

- OCI security-token authentication where required by the environment

- OCI Generative AI access for AI recommendations


Install dependencies:


```bash

python3 -m venv .venv

source .venv/bin/activate

pip install -r requirements.txt

```


## Configuration


Set the required environment variables. Start from `.env.example` and provide real values locally; do not commit them.


```bash

export OCI_PROFILE=YOUR_OCI_PROFILE

export OCI_TENANCY_ID=YOUR_TENANCY_OCID

export OCI_REGION=YOUR_OCI_REGION

export OCI_MODEL_ID=YOUR_GENAI_MODEL_OCID

```


The analyzer normally discovers the cluster from the **current kubectl context**. This avoids hardcoding a cluster OCID.


```bash

kubectl config current-context

```


An explicit cluster OCID can still be supplied as an override:


```bash

python3 oke_cost_analyzer.py --cluster-id YOUR_CLUSTER_OCID --days 30

```


## Usage


Normal run:


```bash

python3 oke_cost_analyzer.py \

  --days 30 \

  --json-out evidence.json

```


Change the lookback window:


```bash

python3 oke_cost_analyzer.py --days 60 --json-out evidence.json

python3 oke_cost_analyzer.py --days 90 --json-out evidence.json

python3 oke_cost_analyzer.py --days 180 --json-out evidence.json

```


Force a complete recollection for the current context/cluster/lookback period:


```bash

python3 oke_cost_analyzer.py \

  --days 30 \

  --json-out evidence.json \

  --rerun

```


Skip GenAI when only raw evidence is needed:


```bash

python3 oke_cost_analyzer.py \

  --days 30 \

  --json-out evidence.json \

  --skip-genai

```


Increase or decrease cost-query concurrency:


```bash

python3 oke_cost_analyzer.py --days 30 --workers 12

```


## Output


The console report includes:


- Worker-node cost collection progress with node name, state, age, and cost availability.

- Node-pool utilization and lookback cost.

- Pod/workload resource allocation vs. current CPU/memory usage.

- HPA min/max/current information.

- A combined OCI Generative AI optimization roadmap.


The JSON evidence file contains machine-readable cluster, node, cost, pod, HPA, and AI-analysis evidence.


## Cost-data behavior


A worker node is not labeled as free when the Usage API returns no billing rows. The analyzer reports:


```text

COST DATA NOT FOUND

```


This distinguishes missing billing evidence from a genuine zero-cost result.


## Safety model


The analyzer is designed as a **read-only analysis tool**.


- It does not resize nodes.

- It does not change Kubernetes resources.

- It does not change HPAs.

- It does not delete cloud resources.

- GenAI recommendations are advisory output only.


Any suggested remediation should be reviewed and validated before being applied to a production cluster.


## Repository hygiene


Do not commit:


- OCI private keys or security tokens

- `.env` files

- `evidence*.json`

- cost checkpoints

- kubeconfig files

- cluster OCIDs or other environment-specific configuration

- logs containing secrets or internal infrastructure details


