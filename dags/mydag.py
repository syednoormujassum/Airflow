from airflow.sdk import dag,task

@dag
def mydag():
    @task
    def training_model_a():
        return 1
    @task
    def training_model_b():
        return 2

    @task
    def training_model_c():
        return 0

    @task.branch
    def choose_best_model(accuracies: list[int]):
        if max(accuracies) > 2:
            return "accurate"
        else:
            return "inaccurate"
        
    @task.bash
    def accurate():
        return "echo 'accurate' "
    
    @task.bash
    def inaccurate():
        return " echo 'inaccurate'"
    
    accuracies=[training_model_a(),training_model_b(),training_model_c()] 
    choose_best_model(accuracies) >> [ accurate(), inaccurate()]


mydag()