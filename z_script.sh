# ---------- subir / parar ----------
docker compose up -d --build s6        # rebuilda e sobe só o s6
docker compose up -d s6                # sobe sem rebuild
docker compose restart s6              # reinicia sem rebuildar
docker compose stop s6                 # para (mantém container e volume)
docker compose down                    # remove container e rede (volume trajectories fica)
docker compose down -v                 # também apaga o volume trajectories (cuidado)

# ---------- logs / status ----------
docker compose ps
docker compose logs -f s6
docker compose logs --tail 50 s6

# ---------- 0. conferir broker ----------
docker compose exec s6 python3 -c "from confluent_kafka.admin import AdminClient; from ods_bus.client import bootstrap_servers; print(sorted(AdminClient({'bootstrap.servers': bootstrap_servers()}).list_topics(timeout=10).topics))"

# ---------- 1. gerar léxico (precisa montar as pastas, senão o resultado se perde) ----------
docker compose run --rm \
  -v "$(pwd)/dataset/features_v2:/app/dataset/features_v2:ro" \
  -v "$(pwd)/lexicon_parquet:/app/lexicon_parquet" \
  s6 python3 -m s6_synthesis.lexicon.build_lexicon \
  --features-dir dataset/features_v2 --output-dir lexicon_parquet

# ---------- 2. testar o S6 ----------
# simular o A6 pedindo síntese (o s6 precisa estar rodando)
docker compose exec s6 python3 -m ods_bus.debug synth ALUNO BANCO
docker compose exec s6 python3 -m ods_bus.debug synth ALUNO BANCO --full
docker compose exec s6 python3 -m ods_bus.debug synth ALUNO BANCO --marker INTERROGATIVA_SN

# ver o que o I4 está publicando (terminal separado)
docker compose exec s6 python3 -m ods_bus.debug tail ods.i4.sign ods.i4.facial_marker --max 30 --timeout 120 --full --truncate 3

# ver as replies e trajetórias publicadas pelo S6
# docker compose exec s6 python3 -m ods_bus.debug tail ods.s6.synthesis.reply --from-start --max 5 --timeout 60 --full --truncate 3
docker compose exec s6 python3 -m ods_bus.debug tail ods.s6.synthesis.trajectory --max 5 --timeout 60 --full --truncate 3 --from-start
docker compose exec s6 python3 -m ods_bus.debug tail ods.s6.synthesis.command    --max 5 --timeout 60 --full --truncate 3 --from-start

# ---------- 3. shell ----------
docker compose exec s6 bash            # no container em execução
docker compose run --rm s6 bash        # container novo e descartável

# ---------- ao terminar (crédito do GCP) ----------
docker compose stop s6

# ---------- limpeza de disco ----------
docker image prune -f
docker builder prune -f
docker system df