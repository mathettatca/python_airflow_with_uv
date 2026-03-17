# Tạo file scripts/inspect_dagbag.py
from airflow.models import DagBag

dagbag = DagBag(
    dag_folder="dags/",
    include_examples=False
)

print("=== DAGs loaded ===")
for dag_id, dag in dagbag.dags.items():
    print(f"  {dag_id}: {len(dag.tasks)} tasks")

print("\n=== Import Errors ===")
for file, error in dagbag.import_errors.items():
    print(f"  {file}: {error}")