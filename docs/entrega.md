# O pedido foi salvo. Quem garante o envio?

Na raiz do projeto, com Node 24.7, execute

```sh
node scripts/delivery.mjs
```

Uma chamada produz um JSON com a lista `rows`. Compare linhas do mesmo cenário. O laboratório usa pedidos sintéticos de R$ 42, SQLite em disco e um destino HTTP local em `127.0.0.1`. As operações são sequenciais.

## Como interpretar

Distinga quatro coisas. O **pedido** é a venda persistida. A **pendência** é a obrigação de entregar o evento. A **tentativa** é o envio HTTP. O **efeito** é a cobrança simulada gravada no destino. Uma resposta perdida pode gerar duas tentativas e um único efeito.

Confira os IDs individualmente. Dois efeitos para o pedido 1 não compensam a ausência do pedido 2. Um pedido recusado antes de gravar e uma transação revertida não contam como vendas perdidas. Um pedido salvo que termina sem efeito e sem pendência exige reconciliação.

| Estratégia | O que sobrevive ao reinício | Custo operacional |
| --- | --- | --- |
| `direct` | O pedido. A tentativa de envio fica na memória. | O produtor chama o destino e precisa lidar com a indisponibilidade. |
| `outbox` | Pedido e pendência gravados na mesma transação. | Uma tabela no banco da aplicação e uma rotina para reenviar pendências. |
| `log` | O pedido e, após uma segunda gravação, o histórico com cursor de leitura. | Outro arquivo, uma rotina de consumo e uma política de retenção a definir. |
| `journal` | Pedido e histórico na mesma transação. A confirmação avança só o cursor do grupo. | Duas tabelas extras, rotina de consumo e política de retenção ainda por definir. |

## Onde provocar a falha

| Cenário | O que verificar |
| --- | --- |
| `healthy` | Uma entrega normal estabelece a referência. |
| `between` | O produtor cai após inserir o pedido, antes de publicar. Na outbox e no journal a transação ainda está aberta. No envio direto e no log separado o pedido já foi confirmado. |
| `committed` | O produtor cai após concluir as gravações, antes do HTTP. Confira quem consegue retomar o envio. |
| `down` | O destino está desligado. Observe o que resta quando ele volta. |
| `timeout` | O cliente para de esperar. Aqui a falha antecede o efeito. Em uso real, o tempo esgotado por si só não revela se houve cobrança. |
| `lost` e `duplicate` | O destino registra a cobrança e perde a resposta. Repita com e sem deduplicação. O envio direto só tenta novamente em memória nesses dois casos. |
| `backlog` | Com respostas 503, ofereça cinco pedidos. As filas aceitam até três pendências e recusam o excedente antes de gravar. Esse limite não restringe o tamanho do histórico. |

## O que aconteceu

Uma [execução registrada](delivery-results.json) no Windows com Node 24.7.0 cobre 32 combinações. Cada célula usa bancos novos. As falhas são deliberadas e as contagens não representam taxas esperadas em produção.

| Cenário | Direto | Outbox | Log separado | Journal |
| --- | --- | --- | --- | --- |
| Normal, tempo inicial | 38,5 ms | 26,1 ms | 34,8 ms | 25,2 ms |
| Destino desligado, tempo de recuperação | Sem retomada | 40,9 ms | 34,0 ms | 27,0 ms |
| Timeout antes do efeito | Sem cobrança | 1 cobrança | 1 cobrança | 1 cobrança |
| Resposta perdida com deduplicação | 1 cobrança | 1 cobrança | 1 cobrança | 1 cobrança |
| Resposta perdida sem deduplicação | 2 cobranças | 2 cobranças | 2 cobranças | 2 cobranças |
| Queda entre gravações | Pedido sem evento | Transação desfeita | Pedido sem evento | Transação desfeita |
| Queda após as gravações | Pedido sem evento | 1 cobrança | 1 cobrança | 1 cobrança |
| Cinco pedidos com HTTP 503 | 5 salvos sem cobrança | 3 entregues e 2 recusados | 3 entregues e 2 recusados | 3 entregues e 2 recusados |

Em `between` e `committed` um subprocesso termina abruptamente com código 73. Nos demais casos de falha, fechamos e reabrimos as conexões SQLite e o servidor. O destino persiste os efeitos. Em `lost` e `duplicate` o chamador direto ainda conhece o pedido e repete a chamada. Nos demais erros ele não mantém obrigação de reenvio. Em `backlog` o primeiro evento pendente volta a ser tentado a cada inclusão aceita, antes da drenagem em ordem. Nenhum pedido recusado entra no banco.

Leia `orders` como vendas salvas e `accepted` como publicações aceitas. Para as filas, o aceite ocorre na gravação durável, inclusive quando o produtor termina imediatamente após ela. Para o envio direto, só o HTTP 204 confirma a entrega. Por isso `lostAccepted` igual a zero em todas as linhas não significa cobertura de todas as vendas. Consulte `missing` para identificar pedidos salvos sem efeito ao final e `pendingAfter` para saber se haverá outra tentativa. Os arrays de IDs permitem auditar as contagens. O cenário `duplicate` deliberadamente deixa a segunda cobrança acontecer.

O tempo `firstMs` inclui a submissão e o envio inicial, todo o lote quando há cinco pedidos ou a inicialização do subprocesso e reabertura da base em caso de queda. `recoveryMs` inclui reabrir as conexões, iniciar o destino e repetir os envios pendentes. É nulo quando não há reenvio. Uma medição por célula não permite ordenar estratégias por desempenho. Os tempos não incluem espera por um agendador ou indisponibilidade prolongada.

## Decisão de arquitetura

Para uma cobrança por venda, experimente primeiro a outbox quando a aplicação controla a transação de negócio. Confirme o envio somente após o destino responder com sucesso. O destino precisa registrar a chave de idempotência e o efeito juntos. O laboratório usa o ID do pedido para uma única operação. Com múltiplas origens ou operações, inclua essas dimensões na chave.

Se uma equipe nova precisar reler vendas antigas, o journal usa a própria tabela de eventos como histórico transacional. No teste, auditoria começou depois das duas primeiras confirmações de financeiro e recuperou os dois eventos sem mover a posição de financeiro. O laboratório só limita pendências do financeiro. A auditoria pode ficar arbitrariamente atrasada e o histórico cresce sem expiração. A checagem de capacidade pressupõe um único produtor sequencial. A leitura e a confirmação são separadas. Com vários despachantes, seria preciso coordenar o processamento do mesmo registro.

Em uma arquitetura serverless, uma função agendada poderia buscar lotes pendentes em um banco durável compartilhado. Ainda seria preciso limitar concorrência, coordenar tentativas simultâneas e definir o atraso máximo aceitável. O laboratório mede um destino local, sem provedor de nuvem, múltiplos despachantes ou falha de máquina.
