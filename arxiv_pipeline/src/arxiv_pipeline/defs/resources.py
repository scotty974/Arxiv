import os

import dagster as dg
import psycopg2
from dagster_aws.s3 import S3Resource


class PostgresResource(dg.ConfigurableResource):
    host: str
    port: int = 5432
    user: str
    password: str
    database: str

    def get_connection(self):
        return psycopg2.connect(
            host=self.host,
            port=self.port,
            user=self.user,
            password=self.password,
            dbname=self.database,
        )


@dg.definitions
def resources():
    return dg.Definitions(
        resources={
            # SeaweedFS expose une API S3 : endpoint local par defaut,
            # surcharge par les variables d'environnement dans docker compose
            "s3": S3Resource(
                endpoint_url=os.getenv("S3_ENDPOINT_URL", "http://localhost:8333"),
                aws_access_key_id=os.getenv("AWS_ACCESS_KEY_ID", "dagster"),
                aws_secret_access_key=os.getenv("AWS_SECRET_ACCESS_KEY", "dagster-secret-key"),
                region_name="us-east-1",
            ),
            # Entrepot gold
            "postgres": PostgresResource(
                host=os.getenv("POSTGRES_HOST", "localhost"),
                user=os.getenv("POSTGRES_USER", "warehouse"),
                password=os.getenv("POSTGRES_PASSWORD", "warehouse"),
                database=os.getenv("POSTGRES_DB", "warehouse"),
            ),
        }
    )
