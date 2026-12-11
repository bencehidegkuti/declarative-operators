import kopf
import kubernetes

LABEL = "team"
MANAGED = "team-label.example.com/managed"

def reconcile(namespace):
    api = kubernetes.client.CoreV1Api()

    try:
        ns = api.read_namespace(namespace)
    except kubernetes.client.ApiException as e:
        if e.status == 404:
            return
        raise
    team = (ns.metadata.labels or {}).get(LABEL) 

    for pod in api.list_namespaced_pod(namespace).items:
        patch = pod_patch(pod, team)
        if patch is not None:
            api.patch_namespaced_pod(pod.metadata.name, namespace, {"metadata": patch})


def pod_patch(pod, team):
    labels = pod.metadata.labels or {}
    managed = (pod.metadata.annotations or {}).get(MANAGED) == "true"

    if team is not None:
        if labels.get(LABEL) == team and managed:
            return None
        return {"labels": {LABEL: team}, "annotations": {MANAGED: "true"}}
    if managed:
        return {"labels": {LABEL: None}, "annotations": {MANAGED: None}}
    return None

@kopf.on.event("namespaces")
def namespace_event(name, **_):
    reconcile(name)


@kopf.on.event("pods")
def pod_event(namespace, **_):
    reconcile(namespace)
