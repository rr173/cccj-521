FROM python:3.11-slim

WORKDIR /srv
RUN pip install --no-cache-dir "redis>=5.0" "rq>=2.0"
COPY app /srv/app
ENV PYTHONPATH=/srv PYTHONUNBUFFERED=1

# 容器角色由 ROLE 决定: worker / producer / api
COPY scripts/entrypoint.sh /usr/local/bin/entrypoint.sh
RUN chmod +x /usr/local/bin/entrypoint.sh
ENTRYPOINT ["/usr/local/bin/entrypoint.sh"]
