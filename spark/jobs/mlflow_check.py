import mlflow

mlflow.set_tracking_uri("http://mlflow:5000")
mlflow.set_experiment("test-connexion")
with mlflow.start_run():
    mlflow.log_param("verif", "ok")
    mlflow.log_metric("score", 0.5)
    with open("/tmp/hello.txt", "w") as f:
        f.write("bonjour MLflow")
    mlflow.log_artifact("/tmp/hello.txt")
print("MLflow OK")