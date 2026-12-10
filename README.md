# Lab 03 — Contratos de Eventos (Data Contracts) e Consumer Idempotente

Projeto prático desenvolvido na Pós-Graduação em Engenharia de Dados focado em arquitetura orientada a eventos com **Apache Kafka**, validação de **JSON Schema** (na origem e no destino), **Dead Letter Queue (DLQ)** e persistência idempotente no **PostgreSQL**.

---

## Arquitetura do Fluxo

```text
                  contratos/ (JSON Schema v1 / v2)
                   /                            \
                  v                              v
producer.py --> valida --> Kafka (3 partições) --> consumer.py --> valida --> PostgreSQL
 (publica)    (origem)   delivery.pedidos.v1        (lê)         (destino)   - pedidos
                                                      |                       - eventos_processados
                                                      +--(inválido)--> DLQ: delivery.pedidos.v1.dlq
```

---

## O que foi implementado e validado

* **Contratos Versionados (`contratos/`):** Schemas explícitos para cabeçalho e payloads de eventos (`v1` e `v2`), garantindo validação tanto antes da publicação quanto no consumo.
* **Compatibilidade de Schema (`compatibilidade.py`):** Verificação automatizada de retrocompatibilidade entre versões (`v1 -> v2` compatível; `v3` reprovada por quebra de contrato).
* **Idempotência no PostgreSQL (`repositorio.py`):** Controle transacional usando `INSERT ... ON CONFLICT (event_id) DO NOTHING` na tabela `eventos_processados`, impedindo efeitos duplicados em casos de reenvio ou queda do consumer antes do commit.
* **Contenção de Falhas via DLQ:** Eventos fora do contrato ou fora de ordem lógica são roteados para `delivery.pedidos.v1.dlq` com metadados do erro nos headers, sem bloquear a partição.

---

## Arquivos Criados e Modificados no Desafio (`PedidoCancelado`)

Para atender ao desafio de implementar o fluxo de cancelamento de pedidos ponta a ponta, foram criados e alterados os seguintes arquivos:

| Arquivo | Localização | Ação | O que foi feito |
| :--- | :--- | :--- | :--- |
| `pedido_cancelado.v1.json` | `contratos/pedido_cancelado.v1.json` | Criado | Define o contrato JSON Schema (draft 2020-12) para o payload do evento `PedidoCancelado` v1, exigindo os campos obrigatórios `motivo` e `cancelado_por` como strings não vazias (`minLength: 1`). |
| `repositorio.py` | `repositorio.py` (raiz) | Modificado | Adicionado o mapeamento `"PedidoCancelado": "CANCELADO"` ao dicionário `STATUS`, permitindo que a máquina de estados atualize o registro do pedido no PostgreSQL para `CANCELADO` de forma idempotente. |
| `cancelar.py` | `cancelar.py` (raiz) | Criado | Script produtor que monta e publica o evento `PedidoCancelado` (versão 1) no tópico `delivery.pedidos.v1` para um `order_id` existente (`ped-cf7a8a90`), validando o payload contra o novo schema antes do envio. |
| `evidencias_execucao.txt` | `evidencias_execucao.txt` (raiz) | Criado | Registra os logs completos de execução no terminal: criação dos pedidos iniciais, disparo do cancelamento, consumo idempotente (ignorando 12 eventos já processados e aplicando o `PedidoCancelado`) e consulta final no PostgreSQL confirmando `status = CANCELADO`. |

---

## Como executar localmente

1. **Subir a infraestrutura (Kafka, Kafka UI e PostgreSQL):**
   ```bash
   docker compose up -d
   ```

2. **Instalar dependências Python:**
   ```bash
   pip install confluent-kafka jsonschema psycopg2-binary
   ```

3. **Criar os tópicos versionados:**
   ```bash
   python criar_topicos.py
   ```

4. **Publicar eventos e processar no banco:**
   ```bash
   python producer.py --pedidos 2
   python consumer.py --sair-ocioso 8
   ```

5. **Testar o fluxo de cancelamento (Desafio):**
   ```bash
   python cancelar.py
   python consumer.py --grupo g-cancel --sair-ocioso 8
   ```

6. **Encerrar o ambiente:**
   ```bash
   docker compose down -v
   ```
