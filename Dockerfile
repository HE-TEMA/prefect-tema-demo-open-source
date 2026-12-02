FROM python:3.12.3-bookworm
WORKDIR /code
LABEL project_name="prefect-tema-demo"

COPY requirements.txt constraints.txt ./
RUN pip install --no-cache-dir -r requirements.txt -c constraints.txt

COPY . .
CMD ["python", "src/server.py"]
