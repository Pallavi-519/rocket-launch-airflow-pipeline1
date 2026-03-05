import json
import pathlib
from datetime import datetime

import requests
from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator


default_args = {
    "owner": "airflow",
}


with DAG(
    dag_id="download_rocket_launch",
    start_date=datetime(2024, 1, 1),   # Static start date (important)
    schedule="0 6 * * 1,3,5",
    catchup=False,
    default_args=default_args,
) as dag:

    download_launches = BashOperator(
        task_id="download_launches",
        bash_command="curl -o /tmp/launches.json -L https://ll.thespacedevs.com/2.0.0/launch/upcoming",
    )

    def _get_pictures():
        pathlib.Path("/tmp/images").mkdir(parents=True, exist_ok=True)

        with open("/tmp/launches.json") as f:
            launches = json.load(f)
        with open("/tmp/rocket_metadata.json", "w") as f:
            json.dump(launches, f, indent=4)    

        image_urls = [
            launch.get("image")
            for launch in launches.get("results", [])
            if launch.get("image")
        ]

        for image_url in image_urls:
            try:
                response = requests.get(image_url, timeout=10)
                response.raise_for_status()

                image_filename = image_url.split("/")[-1]
                target_file = f"/tmp/images/{image_filename}"

                with open(target_file, "wb") as img_file:
                    img_file.write(response.content)

                print(f"Downloaded {image_filename}")

            except requests.exceptions.RequestException as e:
                print(f"Failed to download {image_url}: {e}")

    get_pictures = PythonOperator(
        task_id="get_pictures",
        python_callable=_get_pictures,
    )

    notify = BashOperator(
        task_id="notify",
        bash_command='echo "There are now $(ls /tmp/images | wc -l) images"',
    )

    download_launches >> get_pictures >> notify