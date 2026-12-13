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



### Build and start Docker containers

Build the custom Airflow image
```bash
docker compose build
docker images
```
![docker_images](screenshots/docker_images.png)


Start Docker containers

```bash
docker compose up -d
```
![docker_compose_up_d](screenshots/docker_compose_up_d.png)


### Configure Airflow connections

We need to establish three connections in Apache Airflow
#### Connection IDs:
- github_conn: Synchronize DAGs from GitHub
- spark_ssh: Execute PySpark applications remotely
- s3_conn: Access RustFS object storage


Open Apache Airflow: https://localhost:8081
![open_airflow](screenshots/open_airflow.png)

Create the GitHub connection: Admin → Connections → Add Connection
![create_github_connection_from_airflow](screenshots/create_github_connection_from_airflow.png)

Verify GitHub synchronization

```bash
docker compose logs --tail=80 airflow-dag-processor
```

If authentication errors persist after saving the connection, restart the DAG processor:
```bash
docker compose restart airflow-dag-processor
```

Create the Spark SSH connection
Navigate again to: Admin → Connections → Add Connection
![create_spark_ssh_connection](screenshots/create_spark_ssh_connection.png)

Verify that SSH is running inside Spark
```bash
docker compose exec spark_client service ssh status
```

Test whether Airflow can communicate with the Spark container:
```bash
docker compose exec airflow-scheduler ssh \
  -o StrictHostKeyChecking=no \
  ssh_train@spark_client \
  "whoami && python3 --version"
```


Create the RustFS connection
Navigate to: Admin → Connections → Add Connection
![rustfs_connection_from_airflow](screenshots/rustfs_connection_from_airflow.png)


Three Airflow connections are configured to integrate GitHub, Spark and RustFS with the DataOps pipeline. 
The Git connection enables automatic DAG synchronization through GitDagBundle, 
the SSH connection enables remote PySpark application execution inside the Spark container, 
and the S3 connection provides access to RustFS object storage. 
Sensitive connection credentials are protected using Airflow's Fernet encryption.


#### Upload the dataset to RustFS

```bash
mkdir -p data
curl -fL \
  https://raw.githubusercontent.com/erkansirin78/datasets/refs/heads/master/dirty_store_transactions.csv \
  -o data/dirty_store_transactions.csv
```
![download_dataset](screenshots/download_dataset.png)


Open the RustFS console: http://localhost:9001
Create the bucket

Inside the RustFS console:
1. Navigate to Buckets.
2. Click Create Bucket.
3. Enter the bucket name dataops-bronze.
4. Create the bucket.
5. Open the newly created bucket.

Create the raw directory and upload the dataset
![upload_dataset_to_rustfs](screenshots/upload_dataset_to_rustfs.png)


#### Configure PostgreSQL and verify database connectivity using DBeaver.

```bash
docker compose ps postgres_target
```

Connect to PostgreSQL using DBeaver
![connect_to_posgresql](screenshots/connect_to_posgresql.png)


Verify Spark → PostgreSQL network connectivity
```bash
docker compose exec spark_client python3 -c \
"import socket; socket.create_connection(('postgres_target', 5432), timeout=5).close(); print('PostgreSQL is reachable from Spark')"
```

Develop the PySpark data cleaning application

Application architecture

```text
RustFS (Bronze Layer)
        │
        ▼
dirty_store_transactions.csv
        │
        ▼
      boto3
        │
        ▼
  PySpark DataFrame
        │
        ├── Remove duplicates
        ├── Handle missing values
        ├── Clean inconsistent strings
        ├── Convert data types
        ├── Clean monetary values
        └── Validate data quality
        │
        ▼
    Spark JDBC
        │
        ▼
    PostgreSQL
        │
        ▼
traindb.public.clean_data_transactions
```


Create the Python application: Extract, Transform, Load (ETL)
```bash
touch dataops_demo/clean_data_transactions.py
```

```text
main()
  │
  ├── create_spark_session()
  │
  ├── Extract
  │     ├── download_dataset()
  │     └── extract_data()
  │
  ├── Transform
  │     └── transform_data()
  │
  ├── Load
  │     └── load_data()
  │
  └── spark.stop()
```


Verify the PostgreSQL JDBC driver
```bash
docker compose exec spark_client \
  bash -c 'find /opt /usr/local -iname "*postgresql*.jar" 2>/dev/null'
```
output: /opt/spark/jars/postgresql-42.7.14.jar


#### Create the DAG file

```bash
touch dags/dataops_pipeline.py
```

Develop the DataOps Airflow DAG
```text
          GitHub (main branch)
                   │
              GitDagBundle
                   │
                   ▼
           dataops_pipeline
                   │
                   ▼
           check_source_data
                   │
                   ▼
           deploy_application
                   │
                   ▼
            execute_pyspark
                   │
                   ▼
              PostgreSQL
```


#### Continuous Integration and Continuous Deployment (CI/CD)
We will use GitHub Actions with a self-hosted runner installed on Ubuntu machine.
The reason is that our Airflow instance runs locally at https://localhost:8081.

```text
PyCharm
    │
    ▼
GitHub dev branch
    │
    ▼
Pull Request
    │
    ▼
Continuous Integration (CI)
    ├── Python syntax validation
    └── Automated tests
    │
    ▼
Review and Approval
    │
    ▼
Merge into main
    │
    ├── GitDagBundle
    │      └── Synchronize DAG and application code
    │
    └── GitHub Actions
           │
           ▼
       Self-hosted Runner (Ubuntu)
           │
           ▼
       Trigger Airflow DAG
           │
           ▼
       check_source_data
           │
           ▼
       deploy_application
           │
           ▼
       execute_pyspark
           │
           ▼
       PostgreSQL
```

Open airflow-git-sync repository and navigate to: Settings → Actions → Runners
Click New self-hosted runner.
![download_configure_runner](screenshots/download_configure_runner.png)

![runner_commands](screenshots/runner_commands.png)

![run_sh_connected_to_github](screenshots/run_sh_connected_to_github.png)

Prepare the GitHub Actions workflow file
```bash
touch .github/workflows/dataops_cicd.yaml
```

#### Implement the GitHub Actions workflow

We will configure two jobs:
- Continuous Integration (CI): Push to dev, pull requests to main, push to main
- Continuous Deployment (CD): Only after a successful CI check on main

Understand the CI/CD workflow

CI
```text
Push to dev
    │
    ▼
GitHub Actions CI
    │
    ├── Validate PySpark syntax
    ├── Validate DAG syntax
    │
    ▼
Success / Failure
```

CD
```text
Merge into main
       │
       ▼
CI validation
       │
       ▼
Self-hosted runner
       │
       ▼
Authenticate with Airflow
       │
       ▼
Check GitDagBundle version
       │
       ▼
Unpause DAG
       │
       ▼
Trigger DAG through REST API
       │
       ▼
Automatically deploy PySpark via SFTP
       │
       ▼
Execute PySpark via SSHOperator
       │
       ▼
Load clean data into PostgreSQL
```

