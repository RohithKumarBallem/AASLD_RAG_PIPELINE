FROM python:3.11-slim
WORKDIR /app
COPY pyproject.toml ./
COPY aasld_rag ./aasld_rag
RUN pip install --no-cache-dir ".[cloud]"
ENV AASLD_BACKEND=cloud
EXPOSE 8000
CMD ["uvicorn", "aasld_rag.api.app:app_factory", "--factory", "--host", "0.0.0.0", "--port", "8000"]
