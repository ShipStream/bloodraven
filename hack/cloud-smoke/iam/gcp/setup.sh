#!/usr/bin/env bash
# One-time GCP setup for the GKE smoke test. Prints the commands; review
# and run them yourself (bash setup.sh | bash, or copy them one by one).
#   PROJECT_ID=my-ci-project bash hack/cloud-smoke/iam/gcp/setup.sh
set -euo pipefail
: "${PROJECT_ID:?set PROJECT_ID}"
REPO="ShipStream/bloodraven"
SA="bloodraven-cloud-smoke@$PROJECT_ID.iam.gserviceaccount.com"
cat <<CMDS
gcloud services enable compute.googleapis.com container.googleapis.com iam.googleapis.com iamcredentials.googleapis.com sts.googleapis.com --project $PROJECT_ID
gcloud iam roles create bloodravenCloudSmoke --project $PROJECT_ID --file $(dirname "$0")/ci-role.yaml
gcloud iam service-accounts create bloodraven-cloud-smoke --project $PROJECT_ID --display-name "Bloodraven cloud smoke (GitHub Actions)"
gcloud projects add-iam-policy-binding $PROJECT_ID --member serviceAccount:$SA --role projects/$PROJECT_ID/roles/bloodravenCloudSmoke --condition None
gcloud projects add-iam-policy-binding $PROJECT_ID --member serviceAccount:$SA --role roles/container.clusterAdmin --condition None
# GKE nodes run as the Compute Engine default service account; the CI account must be able to attach it.
gcloud iam service-accounts add-iam-policy-binding \$(gcloud iam service-accounts list --project $PROJECT_ID --filter='email~-compute@developer.gserviceaccount.com' --format='value(email)') --project $PROJECT_ID --member serviceAccount:$SA --role roles/iam.serviceAccountUser
gcloud iam workload-identity-pools create github --project $PROJECT_ID --location global --display-name "GitHub Actions"
gcloud iam workload-identity-pools providers create-oidc bloodraven --project $PROJECT_ID --location global --workload-identity-pool github --issuer-uri https://token.actions.githubusercontent.com --attribute-mapping "google.subject=assertion.sub,attribute.repository=assertion.repository,attribute.environment=assertion.environment" --attribute-condition "assertion.repository == '$REPO' && assertion.environment == 'cloud-smoke'"
gcloud iam service-accounts add-iam-policy-binding $SA --project $PROJECT_ID --role roles/iam.workloadIdentityUser --member "principalSet://iam.googleapis.com/projects/\$(gcloud projects describe $PROJECT_ID --format='value(projectNumber)')/locations/global/workloadIdentityPools/github/attribute.repository/$REPO"
# Then set in the cloud-smoke environment:
#   CLOUD_SMOKE_GCP_PROJECT=$PROJECT_ID
#   CLOUD_SMOKE_GCP_SERVICE_ACCOUNT=$SA
#   CLOUD_SMOKE_GCP_WORKLOAD_IDENTITY_PROVIDER=projects/<project number>/locations/global/workloadIdentityPools/github/providers/bloodraven
CMDS
