def build_active_tasks_payload(tasks: list[dict]) -> dict:
    return {
        "tasks": tasks,
    }


def build_task_id_payload(task_id: str) -> dict:
    return {
        "task_id": task_id,
    }
