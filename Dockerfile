FROM python@sha256:a83ba18aef0f865b1a4a611c2cf460fe446f2795673bbb9fe43be570439e3b39

WORKDIR /app

# Named contexts contain only bound public source/wheel files. See LOCAL_BUILD.md.
COPY --from=dependency_cache / /wheels/
COPY requirements.lock /app/requirements.lock
RUN python -m pip install --no-index --find-links=/wheels --require-hashes -r requirements.lock

COPY --from=prefect_source / /app/vendor/prefect/
COPY --from=pygeoapi_source / /app/vendor/pygeoapi/
COPY data-management-client /app/data-management-client/
COPY requirements_nodeps.txt pyproject.toml /app/
COPY processor /app/processor/
RUN python -m pip install --no-index --no-deps --no-build-isolation -r requirements_nodeps.txt \
    && python -m pip install --no-index --no-deps --no-build-isolation /app/data-management-client /app \
    && python -m pip check

# copy runner
COPY run.sh .
COPY ressources /app/ressources/
RUN chmod 755 /app/run.sh && mkdir -p /app/results

ENV PYTHONUNBUFFERED=1 PYTHONPATH=/app:/app/processor PREFECT_SERVER_ANALYTICS_ENABLED=false
CMD ["./run.sh"]
