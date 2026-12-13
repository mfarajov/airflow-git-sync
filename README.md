# DATAOPS

In this task, I will step into the role of a Data Engineer to build a data pipeline designed for processing and delivering clean data to end-users. 
The goal is to handle daily incoming datasets stored in object storage, clean the data, and load it into a database for business users to consume.

As a Data Engineer, the responsibilities will involve implementing the steps detailed below to ensure seamless ingestion, transformation, and delivery of high-quality data. 
This assignment will test the ability to work with modern data engineering tools and frameworks, including RustFS, Airflow, PySpark, and CI/CD pipelines.


### Creating the Project structure. 

Execute in terminal:

```bash
mkdir -p dags
mkdir -p logs
mkdir -p plugins
mkdir -p config/certs
mkdir -p dataops_demo
mkdir -p screenshots
mkdir -p tests
mkdir -p .github/workflows
```

Creating initial files:

```bash
touch .gitignore
touch .env
touch .env.example
```
![create_initial_project_files](screenshots/create_initial_project_files.png)

Copy the following Project Configuration files:
- docker-compose.yaml: Defines and configures the Docker services required for the project, including Apache Airflow, PostgreSQL, RustFS and Spark.
- Dockerfile: Builds a customized Apache Airflow Docker image with additional dependencies and tools required for the data pipeline.
- requirements.txt: Lists the additional Python packages and Airflow providers to be installed in the custom Airflow image.

Initialize Git in the project
```bash
git init -b main
git status
```

Adding a PostgreSQL target database
We will add a separate PostgreSQL service for storing our cleaned transaction data.

```docker-compose
  postgres_target:
    container_name: dataops_postgres
    image: postgres:16
    restart: always
    environment:
      POSTGRES_USER: ${TARGET_POSTGRES_USER}
      POSTGRES_PASSWORD: ${TARGET_POSTGRES_PASSWORD}
      POSTGRES_DB: traindb
    ports:
      - "5433:5432"
    volumes:
      - postgres-target-data:/var/lib/postgresql/data
    healthcheck:
      test: ["CMD-SHELL", "pg_isready -U $${POSTGRES_USER} -d traindb"]
      interval: 10s
      timeout: 5s
      retries: 5

volumes:
        postgres-target-data:
```

```requirements
apache-airflow-providers-common-io==1.11.0
apache-airflow-providers-amazon[s3fs]==9.39.0
apache-airflow-providers-ssh
```

The Docker Compose configuration is extended with a separate PostgreSQL service to store the cleaned transaction data. 
Environment variables are used to manage credentials securely, 
and the Airflow SSH provider is added to support remote PySpark application execution within the Spark container.


### Environment Variables and Security
Sensitive credentials are managed through environment variables stored in the .env file, which is excluded from version control. 
The .env.example file provides a reusable configuration template. 
Fernet encryption and JWT authentication are configured for Airflow, while the Spark container is configured to support secure remote application execution through SSH.


Generate HTTPS/SSL certificates
We will generate three files inside the config/certs/ directory
- airflow.crt: Self-signed SSL certificate
- airflow.key: Private key used for HTTPS encryption
- ca-bundle.crt: Trusted certificates for internal and external HTTPS communication

```bash
mkdir -p ./config/certs

openssl req -x509 -nodes -days 365 -newkey rsa:2048 \
  -keyout ./config/certs/airflow.key \
  -out ./config/certs/airflow.crt \
  -subj "/CN=localhost" \
  -addext "subjectAltName=DNS:localhost,DNS:airflow-apiserver,IP:127.0.0.1"
  
```

Set file permissions
```bash
chmod 644 ./config/certs/airflow.crt
chmod 640 ./config/certs/airflow.key
```

Generate the CA bundle
```bash
docker run --rm --entrypoint cat \
  apache/airflow:3.4.0 \
  /etc/ssl/certs/ca-certificates.crt \
  > ./config/certs/ca-bundle.crt
```

Then append the newly generated certificate to the CA bundle:
```bash
cat ./config/certs/airflow.crt >> ./config/certs/ca-bundle.crt
chmod 644 ./config/certs/ca-bundle.crt
```

Verify the certificate
```bash
openssl verify \
  -CAfile ./config/certs/ca-bundle.crt \
  ./config/certs/airflow.crt
```

A self-signed SSL certificate and private key are generated using OpenSSL to enable HTTPS communication in Apache Airflow. 
A custom CA bundle combines public CA certificates with the locally generated certificate, 
allowing Airflow components to communicate securely with each other and external services such as GitHub. 
All generated certificate files are excluded from version control.


### In this step, we will prepare our GitHub repository for CI/CD integration with Apache Airflow.

We create a GitHub repository
![create_git_repository](screenshots/create_git_repository.png)

Generate a GitHub Personal Access Token (PAT)
We will also need this token later for Airflow's github_conn connection.
![generate_personal_access_token](screenshots/generate_personal_access_token.png)


Because the assignment requires development on the dev branch, 
we will initially commit only the .gitignore file to establish the main branch.

```bash
git add .gitignore
git commit -m "Initialize DataOps repository"
```

Connect local project to GitHub
```bash
git remote add origin https://github.com/muradvalehfarajov/airflow-git-sync.git
git -c credential.helper= push -u origin main
```


Create the dev branch
```bash
git switch -c dev
git branch

git -c credential.helper= push -u origin dev
```

Commit our infrastructure configuration
Before adding files, check that your sensitive files are excluded:

```bash
git check-ignore .env config/certs/airflow.key
git add .
git diff --cached --stat
git commit -m "Configure DataOps infrastructure and security"
git -c credential.helper= push origin dev
```
![git_push_origin_dev](screenshots/git_push_origin_dev.png)
