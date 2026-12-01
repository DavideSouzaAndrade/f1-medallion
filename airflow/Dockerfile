# Airflow com o que as DAGs da frente B precisam chamar.
#
# Tres ferramentas que a imagem oficial nao traz:
#
#   gcloud  -- o subir.sh e o parar.sh falam com o Dataflow e o Cloud Run
#              por linha de comando.
#   Beam    -- lancar um job no Dataflow exige o SDK do Beam na maquina que
#              lanca: e ele que empacota o pipeline e o envia.
#   Dataform -- a DAG do lote recalcula Bronze, Silver e Gold por ele.
#
# O Beam vai num venv SEPARADO, em /opt/beam, e nao junto do Airflow. Os
# dois fixam versoes de grpcio, protobuf e google-cloud-* e instalar um
# sobre o outro quebra os dois. O subir.sh ja aceita a variavel PYTHON, que
# e por onde a DAG aponta para esse venv.
# O Dataform e um pacote de Node. Vem de um estagio a parte para a imagem
# final receber so o executavel e o pacote, e nao o apt de Node inteiro.
FROM node:20-bookworm-slim AS dataform
RUN npm install --prefix /opt/dataform --no-audit --no-fund @dataform/cli@3.0.0

FROM apache/airflow:2.10.5-python3.11

USER root

# O gcloud oficial via apt, para o container nao depender de um curl de
# instalador a cada build.
RUN apt-get update \
 && apt-get install -y --no-install-recommends curl gnupg apt-transport-https ca-certificates \
 && echo "deb https://packages.cloud.google.com/apt cloud-sdk main" > /etc/apt/sources.list.d/gcloud.list \
 && curl -fsSL https://packages.cloud.google.com/apt/doc/apt-key.gpg \
      | gpg --dearmor -o /usr/share/keyrings/cloud.google.gpg \
 && sed -i 's|^deb |deb [signed-by=/usr/share/keyrings/cloud.google.gpg] |' \
      /etc/apt/sources.list.d/gcloud.list \
 && apt-get update \
 && apt-get install -y --no-install-recommends google-cloud-cli \
 && rm -rf /var/lib/apt/lists/*

# O venv do Beam, isolado do Airflow.
#
# Le o streaming/requirements.txt do proprio repositorio -- o contexto do
# build e a raiz do projeto, definida no docker-compose.yml. Copiar o
# arquivo para ca criaria uma segunda fonte da verdade que divergiria na
# primeira atualizacao de versao.
COPY streaming/requirements.txt /tmp/beam-requirements.txt
RUN python -m venv /opt/beam \
 && /opt/beam/bin/pip install --no-cache-dir --upgrade pip \
 && /opt/beam/bin/pip install --no-cache-dir -r /tmp/beam-requirements.txt \
 && chown -R airflow: /opt/beam

# O diretorio de configuracao do gcloud, com o dono certo.
#
# Nao e detalhe: o compose monta um volume nomeado aqui, e um volume nomeado
# herda dono e permissoes do diretorio CORRESPONDENTE NA IMAGEM. Se o
# diretorio nao existe, o Docker o cria como root -- e o container roda como
# uid 50000, entao o gcloud falha com
# "Permission denied: /home/airflow/.config/gcloud/credentials.db" e fica
# sem identidade nenhuma, mesmo com o servidor de metadados respondendo.
RUN mkdir -p /home/airflow/.config/gcloud \
 && chown -R 50000:0 /home/airflow/.config \
 && chmod -R u+rwX /home/airflow/.config

USER airflow

# Os providers que as DAGs importam. Vem na imagem oficial, mas fixar aqui
# documenta a dependencia e protege de uma imagem base mais magra.
RUN pip install --no-cache-dir \
      "apache-airflow-providers-google>=10.21" \
      "apache-airflow-providers-http>=4.13"

# O Dataform, por ultimo: as camadas de cima (gcloud, Beam) levam minutos e
# a VM reconstroi a imagem ao ligar. Aqui no fim, ela as reaproveita.
#
# O npm vai junto porque o CLI baixa o @dataform/core na versao que o
# workflow_settings.yaml pede, a cada compilacao.
USER root
COPY --from=dataform /usr/local/bin/node /usr/local/bin/node
COPY --from=dataform /usr/local/lib/node_modules/npm /usr/local/lib/node_modules/npm
COPY --from=dataform /opt/dataform /opt/dataform
RUN ln -s /usr/local/lib/node_modules/npm/bin/npm-cli.js /usr/local/bin/npm \
 && ln -s /opt/dataform/node_modules/.bin/dataform /usr/local/bin/dataform
ENV DATAFORM=dataform
USER airflow
