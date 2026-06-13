# Log Shipping Agent

Agente de envio de logs de baixíssimo impacto para Linux — monitora arquivos de log rotativos, compacta em tempo real e envia para um endpoint centralizado via HTTP/S, operando dentro de um teto estrito de **20 MB de RAM**.

---

## Arquitetura

```
┌──────────────┐      ┌──────────────┐      ┌─────────────┐      ┌─────────────┐
│  Log Monitor │────▶│  Compressor  │────▶│   Storage   │────▶│   Sender    │
│  (inotify +  │      │  (zlib/gzip) │      │  (SQLite +  │      │  (HTTP/S +  │
│   polling)   │      │              │      │  backpress) │      │  backoff)   │
└──────────────┘      └──────────────┘      └─────────────┘      └──────┬──────┘
                                                                        │
                                                                ┌───────▼───────┐
                                                                │   Endpoint    │
                                                                │ Centralizado  │
                                                                └───────────────┘
```

### Pipeline

1. **Log Monitor** — Detecta novas linhas em arquivos monitorados via inotify (zero-CPU quando idle) com fallback para polling. Detecta rotação por mudança de inode e truncamento por redução de tamanho.
2. **Compressor** — Compacta cada chunk com zlib/gzip nível configurável. Processamento por chunks garante que nunca um arquivo inteiro é carregado em RAM.
3. **Storage** — Fila persistente em SQLite (WAL mode). Dados duráveis mesmo se o processo crashar. Backpressure automático: `pause_ingest` (rejeita novos chunks) ou `drop_oldest` (descarta os mais antigos).
4. **Sender** — HTTP/S POST com timeout obrigatório (10s default), retry exponencial com jitter, e circuit-breaker leve (penaliza delays após falhas consecutivas). Batch de chunks respeitando `max_payload_size`.

### Decisões Técnicas para Baixo Impacto

| Restrição | Estratégia |
|-----------|-----------|
| **RAM < 20 MB** | Processamento por chunks (256 KB), SQLite como fila (dados compactados ficam nas páginas do DB), buffers parciais de linha limitados |
| **CPU idle** | inotify como primário (zero syscall quando não há eventos), polling apenas como safety net (2s interval) |
| **Disco limitado** | Backpressure com 2 estratégias configuráveis, cleanup periódico de chunks antigos |
| **Rede instável** | Fila SQLite persistente, retry com backoff exponencial + jitter, status `sending` evita re-envio duplicado |

---

## Instalação

### Via pip (recomendado)

```bash
python3 -m venv /opt/log-agent-venv
source /opt/log-agent-venv/bin/activate
pip install .
```

### Via Docker

```bash
docker build -t log-shipping-agent .
docker run -d \
  -v /var/log:/var/log:ro \
  -v /var/lib/log-shipping-agent:/var/lib/log-shipping-agent \
  -v /etc/log-shipping-agent:/etc/log-shipping-agent \
  -p 9700:9700 \
  log-shipping-agent
```

### Dependências

- Python 3.10+
- `pyyaml` — parsing do config.yaml
- `httpx` — cliente HTTP com timeout
- `structlog` — logs estruturados JSON

---

## Configuração

Copie o arquivo de exemplo e ajuste:

```bash
cp config.yaml /etc/log-shipping-agent/config.yaml
```

### Variáveis Principais

| Seção | Chave | Default | Descrição |
|-------|-------|---------|-----------|
| `agent` | `max_memory_mb` | 20 | Teto de RAM em MB (alerta + auto-flush ao ultrapassar) |
| `agent` | `health_port` | 9700 | Porta do endpoint `/health` (0 = desabilitado) |
| `logs.sources[]` | `path` | — | Caminho do arquivo de log a monitorar |
| `logs` | `read_chunk_size` | 262144 | Tamanho do chunk de leitura (256 KB) |
| `logs` | `flush_interval` | 10 | Segundos antes de flushar chunk parcial |
| `storage` | `max_disk_mb` | 500 | Limite de disco antes de backpressure |
| `storage` | `backpressure_strategy` | `pause_ingest` | `pause_ingest` ou `drop_oldest` |
| `sender` | `endpoint_url` | — | URL do endpoint centralizado |
| `sender` | `timeout` | 10 | Timeout por request em segundos |
| `sender.retry` | `max_retries` | 5 | Tentativas antes de desistir |
| `compressor` | `algorithm` | zlib | `zlib`, `gzip` ou `none` |
| `compressor` | `level` | 6 | Nível de compactação (0–9) |

### Interpolação de Variáveis de Ambiente

Qualquer valor no `config.yaml` suporta `${VAR}` e `${VAR:-default}`:

```yaml
sender:
  endpoint_url: "${LOG_ENDPOINT:-http://localhost:9200/_bulk}"
  headers:
    Authorization: "Bearer ${LOG_AGENT_TOKEN}"
```

---

## Uso

### Linha de Comando

```bash
# Primeiro plano (útil para debug)
log-shipping-agent -c /etc/log-shipping-agent/config.yaml

# Como daemon (double-fork)
log-shipping-agent -c /etc/log-shipping-agent/config.yaml --daemon

# Modo manutenção: processa fila pendente e sai
log-shipping-agent -c /etc/log-shipping-agent/config.yaml --once
```

### Via systemd

```bash
# Instalar o unit file
sudo cp deploy/log-shipping-agent.service /etc/systemd/system/
sudo systemctl daemon-reload
sudo systemctl enable --now log-shipping-agent

# Status
sudo systemctl status log-shipping-agent

# Logs estruturados
journalctl -u log-shipping-agent -f -o json
```

O unit file já inclui:
- `MemoryMax=30M` / `MemoryHigh=25M` — limites cgroup alinhados com config
- `CPUQuota=10%` — teto de CPU
- `NoNewPrivileges=yes`, `ProtectSystem=strict`, `PrivateTmp=yes` — hardening

### Health Check

```bash
curl http://localhost:9700/health
```

Resposta:

```json
{
  "status": "healthy",
  "timestamp": "2026-06-11T12:00:00Z",
  "version": "1.0.0",
  "uptime_seconds": 86400,
  "memory_rss_mb": 8.3,
  "memory_limit_mb": 20
}
```

---

## Resiliência e Backpressure

### Falha de Rede

Quando o endpoint está indisponível:

1. Chunks compactados são gravados na fila SQLite local (**antes** do ack)
2. O sender tenta com backoff exponencial (1s → 2s → 4s → ... → 60s max)
3. Jitter de 25% evita thundering herd em múltiplos agentes
4. Após 3 falhas consecutivas, delay é multiplicado pelo número de falhas (circuit-breaker leve)
5. Quando a rede retorna, chunks pendentes são enviados em ordem FIFO

### Backpressure de Disco

Quando `max_disk_mb` é atingido:

| Estratégia | Comportamento |
|-----------|---------------|
| `pause_ingest` | Novos chunks são rejeitados até que espaço seja liberado (chunks enviados com sucesso são removidos) |
| `drop_oldest` | Chunks mais antigos são descartados para abrir espaço — preferido quando dados recentes são mais importantes |

### Rotação de Logs

O monitor detecta dois padrões de rotação:

- **move+create** (logrotate default): Mudança de inode → fecha FD antigo, abre novo arquivo a partir do offset 0
- **copytruncate**: Tamanho do arquivo menor que o offset registrado → reseta offset para 0 e relê

---

## Validação de Recursos

### RAM

```bash
# Monitorar RSS em tempo real (executar por 60s)
pid=$(pgrep -f log-shipping-agent)
while kill -0 $pid 2>/dev/null; do
  rss_kb=$(grep VmRSS /proc/$pid/status 2>/dev/null | awk '{print $2}')
  echo "$(date +%H:%M:%S) RSS=${rss_kb:-?} KB"
  sleep 5
done
```

Ou com `smem`:

```bash
smem -p | grep log-shipping
```

**Esperado:** RSS < 20 MB em operação normal (pode atingir ~25 MB brevemente durante compactação de chunks grandes).

### CPU

```bash
# Top por processo (5 amostras, 2s interval)
pidstat -p $(pgrep -f log-shipping-agent) 2 5
```

**Esperado:** CPU ≈ 0% quando idle (sem novos logs). Picos de 5–15% durante compactação e envio.

### Docker

```bash
docker stats --no-stream log-shipping-agent
```

### Teste de Stress

Gerar carga de logs artificialmente:

```bash
# Gerar 10 MB de logs rapidamente
dd if=/dev/urandom bs=1K count=10240 2>/dev/null | \
  base64 | fold -w 120 | \
  while IFS= read -r line; do
    echo "$(date -Iseconds) $line"
  done >> /var/log/app/app.log
```

Monitorar recursos durante o pico.

---

## Formato de Wire

Cada POST contém um ou mais chunks no formato:

```
[4 bytes: tamanho N (big-endian)][N bytes: dados compactados]
[4 bytes: tamanho M (big-endian)][M bytes: dados compactados]
...
```

O receptor deve:
1. Ler 4 bytes para obter o tamanho N
2. Ler N bytes de dados compactados
3. Descompactar com o algoritmo configurado (zlib/gzip)
4. Repetir até esgotar o payload

Cada chunk descompactado contém linhas de log brutas (com `\n`).

---

## Testes

```bash
# Criar venv (se ainda não existe)
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements-dev.txt

# Rodar todos os testes
pytest tests/ -v

# Com cobertura
pytest tests/ -v --cov=src --cov-report=term-missing

# Apenas testes unitários (sem monitor)
pytest tests/ -v -k "not test_log_monitor"
```

### Cobertura Atual

- **config**: Validação de campos, interpolação de env vars, imutabilidade
- **compressor**: Roundtrip zlib/gzip, erros, streaming incremental
- **storage**: Enqueue/dequeue, deduplicação, backpressure (ambas estratégias), cleanup
- **sender**: Retry em 500/429, falha imediata em 4xx, erro de rede, batch splitting, health check
- **log_monitor**: Leitura de novas linhas, detecção de rotação, truncamento, arquivo ausente, labels
- **integration**: Pipeline completo compress→store→decompress, falha de rede preserva dados, backpressure com sender ativo

---

## Estrutura do Projeto

```
log_shipping_agent/
├── src/
│   ├── __init__.py        # Versão do pacote
│   ├── __main__.py        # python -m src.agent
│   ├── agent.py           # Orquestrador principal + daemon + health server
│   ├── config.py          # Loading, validação, env-var interpolation
│   ├── compressor.py      # Compactação zlib/gzip com streaming
│   ├── log_monitor.py     # Monitoramento inotify + polling + rotação
│   ├── storage.py         # Fila persistente SQLite com backpressure
│   └── sender.py          # Envio HTTP/S com retry e circuit-breaker
├── tests/
│   ├── __init__.py
│   ├── test_agent.py      # Integração + pipeline completo
│   ├── test_compressor.py # Unitários de compactação
│   ├── test_config.py     # Unitários de configuração
│   ├── test_log_monitor.py# Unitários de monitoramento
│   ├── test_sender.py     # Unitários de envio
│   └── test_storage.py    # Unitários de armazenamento
├── deploy/
│   └── log-shipping-agent.service  # systemd unit file
├── config.yaml            # Configuração de exemplo
├── setup.py               # Instalação do pacote
├── pyproject.toml          # pytest, ruff, mypy configs
├── requirements.txt        # Dependências de produção
├── requirements-dev.txt    # Dependências de desenvolvimento
├── Dockerfile              # Multi-stage, non-root
├── .dockerignore
├── .gitignore
└── README.md
```

---

## Segurança

- **Sem secrets hardcoded** — use `${ENV_VAR}` no config.yaml
- **systemd hardening** — `NoNewPrivileges`, `ProtectSystem=strict`, `PrivateTmp`
- **Docker non-root** — usuário `logagent` (UID 1001)
- **TLS verify** habilitado por padrão no sender
- **Headers de segurança** no health server
- **Logs estruturados** — nenhum PII/senha é logado pelo agente
- **Input validation** — config.yaml é validado antes do startup

---

## Licença

MIT
