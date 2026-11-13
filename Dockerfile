FROM python:3.12-slim

ARG KUBECTL_VERSION=v1.35.5
ARG TARGETARCH=amd64

RUN apt-get update \
    && apt-get install -y --no-install-recommends ca-certificates curl tzdata \
    && curl -fsSL -o /usr/local/bin/kubectl \
       "https://dl.k8s.io/release/${KUBECTL_VERSION}/bin/linux/${TARGETARCH}/kubectl" \
    && chmod +x /usr/local/bin/kubectl \
    && kubectl version --client \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /app

COPY requirements.txt ./
RUN pip install --no-cache-dir -r requirements.txt

COPY auto_controller.py controller_core.py prometheus_data.py derived_metrics.py \
     actions_executor.py guard_hysteresis.py ./
COPY config.yaml config.k8s.yaml rules.yaml metrics.yaml actions.yaml cost_config.yaml ./
COPY templates/ templates/
COPY static/ static/

RUN useradd --uid 1000 --create-home orchestrator \
    && mkdir -p /app/logs \
    && chown -R orchestrator:orchestrator /app

USER orchestrator
ENV PYTHONUNBUFFERED=1
EXPOSE 8090

CMD ["python", "auto_controller.py"]
