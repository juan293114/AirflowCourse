FROM apache/airflow:3.0.0

COPY requirements.txt /requirements.txt
RUN pip install --no-cache-dir -r /requirements.txt

ADD https://raw.githubusercontent.com/juan293114/AirflowCourse/main/grab.sh /grab.sh
RUN bash /grab.sh || true
