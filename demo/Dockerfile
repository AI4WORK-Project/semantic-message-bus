# SPDX-FileCopyrightText: 2026 Unparallel Innovation, Lda.
# SPDX-License-Identifier: MIT
# Demo console image. Build context is the repository root, so the preset
# schedules come from the same fixtures the pipeline's tests use:
#   docker build -f demo/Dockerfile -t sembus-demo:<tag> .
FROM python:3.12-slim
WORKDIR /app
COPY demo/requirements.txt .
RUN pip install --no-cache-dir --root-user-action=ignore -r requirements.txt
COPY demo/app app
COPY demo/static static
COPY demo/presets presets
COPY artefacts/tests/manufacturing/invalid-schedule.json artefacts/tests/manufacturing/valid-schedule.json fixtures/
ENV PRESETS_DIR=/app/presets FIXTURES_DIR=/app/fixtures PYTHONUNBUFFERED=1
USER 10001
EXPOSE 8000
CMD ["uvicorn", "app.main:from_environment", "--factory", "--host", "0.0.0.0", "--port", "8000"]
