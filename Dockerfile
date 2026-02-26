FROM airbyte/source-github:1.8.40

USER root

COPY manifest.yaml /airbyte/integration_code/manifest.yaml
COPY source_custom_github/ /airbyte/integration_code/source_custom_github/

RUN cp /airbyte/integration_code/source_github/spec.json /airbyte/integration_code/source_custom_github/spec.json

USER airbyte

ENV AIRBYTE_ENTRYPOINT="python /airbyte/integration_code/source_custom_github/run.py"
ENTRYPOINT ["python", "/airbyte/integration_code/source_custom_github/run.py"]
