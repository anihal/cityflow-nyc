# Streamlit dashboard. Build context: repo root.
FROM python:3.12-slim

ENV PYTHONUNBUFFERED=1

# Editable install. At runtime the repo bind mount replaces /opt/cityflow with the live source.
COPY pyproject.toml README.md /opt/cityflow/
COPY src /opt/cityflow/src
RUN pip install --no-cache-dir -e "/opt/cityflow[dashboard]"

WORKDIR /opt/cityflow
EXPOSE 8501
CMD ["streamlit", "run", "dashboard/app.py", "--server.port=8501", "--server.address=0.0.0.0", "--server.headless=true"]
