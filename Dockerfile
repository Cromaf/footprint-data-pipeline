# One image for every step: AWS Lambda (CMD = handler) and ECS Fargate
# (entrypoint `python -m gfn_pipeline <entity> <step> --run-id ...`).
# No secrets, .env or data in the image: settings come from the environment and
# Secrets Manager at runtime (GFN_API_KEY_SECRET_ID, SNOWFLAKE_PASSWORD_SECRET_ID, ...).
# Python 3.12 image = Amazon Linux 2023 (glibc 2.34): current pyarrow/duckdb wheels install
# as-is. The 3.11 image is Amazon Linux 2 (glibc 2.26) and would build them from source.
FROM public.ecr.aws/lambda/python:3.12

ENV ENV=aws

COPY pyproject.toml ${LAMBDA_TASK_ROOT}/build/
COPY src/ ${LAMBDA_TASK_ROOT}/build/src/
RUN pip install --no-cache-dir "${LAMBDA_TASK_ROOT}/build[aws,snowflake]" --target "${LAMBDA_TASK_ROOT}" \
    && rm -rf "${LAMBDA_TASK_ROOT}/build"

# Lambda: override per function with transform_handler / load_handler.
CMD ["gfn_pipeline.handlers.extract_handler"]
