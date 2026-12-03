# S6 — Execução com Docker

Este documento descreve como construir, executar, testar e monitorar o serviço S6 utilizando Docker Compose.

O S6 é responsável por executar o serviço de barramento e processamento de comandos, utilizando o Kafka para comunicação com os demais componentes do projeto.

## 1. Pré-requisitos

- Docker e Docker Compose instalados.
- Arquivo `docker-compose.yml` configurado.
- Arquivo `requirements-s6.txt`.
- Diretório `lexicon_parquet/` com os arquivos do léxico.
- Broker Kafka acessível.
- Código `bus_service.py` disponível no contexto de build.

## 2. Configuração do Kafka

O endereço do broker é configurado pela variável de ambiente `ODS_KAFKA_BOOTSTRAP`.

Crie um arquivo `.env` na mesma pasta do `docker-compose.yml`:

```env
ODS_KAFKA_BOOTSTRAP=34.66.235.91:9093
```

O endereço acima corresponde ao broker de testes na nuvem.

Para utilizar outro broker, basta alterar o valor no `.env`.

O Docker Compose disponibiliza a variável dentro do container por meio de `environment`.

## 3. Construção da imagem

Para construir a imagem do S6:

```bash
docker compose build s6
```

Também é possível construir e iniciar o serviço diretamente:

```bash
docker compose up -d --build s6
```

O Docker utiliza o arquivo `dockerfile.python` e instala as dependências especificadas em `requirements-s6.txt`.

## 4. Execução do S6

Para iniciar o serviço:

```bash
docker compose up -d s6
```

O container executa:

```bash
python bus_service.py \
  --lexicon-dir lexicon_parquet \
  --trajectory-dir /data/trajectories \
  --lexicon-version lexicon-a6-1.3
```

Parâmetros:

- `--lexicon-dir lexicon_parquet`: diretório dos arquivos do léxico.
- `--trajectory-dir /data/trajectories`: diretório utilizado para armazenar trajetórias.
- `--lexicon-version lexicon-a6-1.3`: versão do léxico utilizada pelo serviço.

O container utiliza a política:

```yaml
restart: unless-stopped
```

Isso significa que o Docker tenta reiniciar automaticamente o serviço caso ele encerre inesperadamente. O serviço não será reiniciado automaticamente após uma parada manual.

## 5. Monitoramento

### Acompanhar os logs

```bash
docker compose logs -f s6
```

Para sair do acompanhamento, pressione `Ctrl+C`. O container continua executando.

### Consultar o estado do container

```bash
docker compose ps
```

### Consultar os logs recentes

```bash
docker compose logs --tail 100 s6
```

### Entrar no container

```bash
docker compose exec s6 bash
```

### Verificar a variável do Kafka

```bash
docker compose exec s6 printenv ODS_KAFKA_BOOTSTRAP
```

### Verificar os tópicos disponíveis no Kafka

```bash
docker compose exec s6 python3 -c "from confluent_kafka.admin import AdminClient; from ods_bus.client import bootstrap_servers; print(sorted(AdminClient({'bootstrap.servers': bootstrap_servers()}).list_topics(timeout=10).topics))"
```

Esse comando verifica a conectividade com o broker e lista os tópicos disponíveis.

## 6. Armazenamento de trajetórias

O serviço utiliza um volume Docker nomeado:

```yaml
volumes:
  - trajectories:/data/trajectories
```

Isso significa que os arquivos gravados em `/data/trajectories` permanecem armazenados no volume `trajectories`, mesmo que o container seja removido.

Para consultar os volumes:

```bash
docker volume ls
```

Para inspecionar o volume:

```bash
docker volume inspect <nome_do_volume>
```

O nome efetivo geralmente recebe o prefixo do projeto Compose.

**Importante:** não utilize `docker compose down -v` se quiser preservar as trajetórias, pois esse comando remove os volumes declarados pelo projeto.

## 7. Manutenção

### Parar o S6

```bash
docker compose stop s6
```

O container e os dados permanecem preservados.

### Iniciar novamente

```bash
docker compose start s6
```

### Reiniciar

```bash
docker compose restart s6
```

### Reconstruir e recriar

Após alterações no código, nas dependências ou no Dockerfile:

```bash
docker compose up -d --build s6
```

### Remover o container

```bash
docker compose rm -f s6
```

O volume nomeado permanece preservado.

### Remover o serviço e a rede

```bash
docker compose down
```

Os volumes nomeados são preservados por padrão.

Para remover também os volumes:

```bash
docker compose down -v
```

**Atenção:** a última operação apaga os dados persistidos em `trajectories`.

## 8. Limpeza e espaço em disco

Consultar o espaço disponível:

```bash
df -h
```

Consultar o espaço utilizado pelo Docker:

```bash
docker system df
```

Remover imagens não utilizadas:

```bash
docker image prune -f
```

Remover cache de build:

```bash
docker builder prune -f
```

Evite executar:

```bash
docker system prune -a --volumes -f
```

sem verificar os volumes, pois isso pode remover dados persistentes que não estejam sendo utilizados por containers.

## 9. Resumo rápido

### Iniciar

```bash
docker compose up -d --build s6
```

### Monitorar

```bash
docker compose logs -f s6
```

### Verificar Kafka

```bash
docker compose exec s6 printenv ODS_KAFKA_BOOTSTRAP
```

### Parar

```bash
docker compose stop s6
```

### Reiniciar

```bash
docker compose restart s6
```

### Encerrar e remover o container

```bash
docker compose down
```

O volume `trajectories` permanece preservado, permitindo que o serviço seja iniciado novamente sem perder os dados armazenados.