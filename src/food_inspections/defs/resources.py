import dagster as dg
import s3fs
import pathlib


class HetznerStorage(dg.ConfigurableResource):
    endpoint: str
    bucket: str
    access_key: str
    secret_key: str

    def open(self, object_path: str, mode: str = "wb"):
        fs = s3fs.S3FileSystem(
            key=self.access_key,
            secret=self.secret_key,
            endpoint_url=self.endpoint,
        )
        return fs.open(f"{self.bucket}/{object_path}", mode=mode)

@dg.definitions
def resources():
    return dg.Definitions(resources={
        "hetzner": HetznerStorage(
            endpoint=dg.EnvVar("HETZNER_S3_ENDPOINT"),
            bucket=dg.EnvVar("HETZNER_S3_BUCKET"),
            access_key=dg.EnvVar("HETZNER_S3_ACCESS_KEY"),
            secret_key=dg.EnvVar("HETZNER_S3_SECRET_KEY"),
        )
    })
