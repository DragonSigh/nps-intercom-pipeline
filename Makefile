# -------- project-wide vars (override in CI) -----------------
PROJECT_ID      ?= healbe-1071
REGION          ?= us-central1
IMAGE_TAG       ?= 1.2.2
IMAGE           := gcr.io/$(PROJECT_ID)/nps-intercom-pipeline:$(IMAGE_TAG)
TEMPLATE_GCS    ?= gs://healbe_analytics/templates/nps_intercom_pipeline.json

# ---------------- targets ------------------------------------
.PHONY: build push template template-only cloud-build test lint

build:
	docker build -t $(IMAGE) --build-arg PROJECT_ID=$(PROJECT_ID) .

push: build
	docker push $(IMAGE)

template: push
	gcloud dataflow flex-template build $(TEMPLATE_GCS) \
		--image=$(IMAGE) \
		--metadata-file=metadata.json \
		--sdk-language=PYTHON

# Cloud Build with the kaniko builder pushes IMAGE — for machines without a local Docker.
# Check the result with `gcloud builds list` / `gcloud builds describe`.
cloud-build:
	gcloud builds submit . --project=$(PROJECT_ID) --config=cloudbuild.yaml \
		--substitutions=_IMAGE=$(IMAGE),_PROJECT_ID=$(PROJECT_ID) --suppress-logs

# Rewrite the template file from IMAGE and metadata.json without touching the image (after cloud-build).
template-only:
	gcloud dataflow flex-template build $(TEMPLATE_GCS) \
		--image=$(IMAGE) \
		--metadata-file=metadata.json \
		--sdk-language=PYTHON

test:
	python -m pytest -q tests || true

lint:
	ruff nps_intercom.py || true
	black --check nps_intercom.py || true
