FROM hydraflow-dbt:1.9.3
COPY dbt_events.py /dbt_events.py
ENTRYPOINT ["python","/dbt_events.py"]
