# O que já existe e como testar a diferença

**Aposta para validação.** Um time que nunca viu o serviço de pedidos consegue consumir seu histórico, reproduzir uma falha e descobrir o impacto de mudar o contrato sem subir a aplicação daquele time. Tudo deve funcionar com dados sintéticos, inclusive em CI sem credenciais de produção. Esse é um motivo para adotar o kit mesmo quando a empresa já escolheu o transporte.

As capacidades abaixo vêm da documentação dos projetos. As conclusões e os experimentos são propostas. Não houve benchmark de memória, desempenho ou usabilidade. A ausência de uma função na tabela não indica que o produto não a ofereça.

## Alternativas por problema

| Referência primária | O que já resolve | Consequência para o projeto |
|---|---|---|
| [Watermill SQLite](https://github.com/ThreeDotsLabs/watermill-sqlite) e [WAL do SQLite](https://sqlite.org/wal.html) | Pub/sub embarcado em Go, com dois drivers sem CGO. O projeto sinaliza uso em produção ainda limitado. No WAL do SQLite, leituras e escrita podem coexistir, com um escritor por vez e processos no mesmo host. | Referência para medir instalação local e contenção. Compartilhar o arquivo entre máquinas via volume de rede fica fora do desenho. |
| [NATS JetStream](https://docs.nats.io/concepts/jetstream) e [monitoramento](https://docs.nats.io/learn/monitoring/jetstream-health) | Histórico persistente, replay, acompanhamento de confirmações por consumidor e divisão de trabalho entre réplicas de um consumidor. | É o concorrente mais importante para o modo distribuído. Testar a mesma suíte sobre ele antes de investir em replicação própria. |
| [Redpanda com um broker](https://docs.redpanda.com/labs/docker-compose/single-broker/) | O exemplo oficial oferece API Kafka e console em Docker Compose. Define endereços internos e externos para os clientes. | Boa opção para quem já tem clientes Kafka. Competir pelo número de processos que o usuário configura e pela clareza dos erros. Um nó não demonstra alta disponibilidade nem baixo consumo de memória. |
| [Durable Streams](https://durablestreams.com/concepts) e [guia para servidores](https://durablestreams.com/building-a-server) | Leitura incremental por HTTP com posição opaca e escrita persistente. O protocolo permite implementações com diferentes armazenamentos. | Avaliar reuso para leitura remota. Retomar uma leitura é diferente de comprovar que uma função concluiu seu efeito externo. |
| [Inngest](https://www.inngest.com/docs/reference/typescript/functions/triggers) e [Encore](https://encore.dev/docs/ts) | Inngest tem gatilhos tipados e validação por esquema. Encore permite declarar infraestrutura de pub/sub em TypeScript. | Inferência de tipos é requisito básico. Verificar também mensagens antigas e entradas de clientes sem tipagem estática. |
| [AWS Lambda assíncrono](https://docs.aws.amazon.com/lambda/latest/dg/invocation-async-error-handling.html) | O serviço administra uma fila interna, tentativas e expiração. Mesmo um evento processado com sucesso pode chegar novamente. | Chamar uma função diretamente pode simplificar a implantação. Ainda é preciso escolher quem guarda o histórico e como o destino trata duplicatas. |
| [Buf](https://buf.build/docs/breaking/quickstart/) | Verifica automaticamente quebras em Protobuf frente a uma versão anterior. | Reutilizar a verificação caso se escolha Protobuf. Acrescentar o vínculo entre cada versão em uso e o time consumidor, com grau de cobertura explícito. |

## Experimento sem broker dedicado

Considere um pedido confirmado e dois destinos, faturamento e análise. Desligue análise por dez minutos. Derrube o processo de faturamento depois de registrar a cobrança simulada e antes de responder. Cadastre uma terceira assinatura após a recuperação.

| Variante | Quem mantém o histórico | O que observar |
|---|---|---|
| Chamadas HTTP diretas sem persistência | Ninguém | O produtor precisa lidar com a indisponibilidade. A terceira assinatura não consegue reconstruir os pedidos pelo transporte. Serve como controle. |
| Registro local com despacho HTTP | Banco da aplicação, com registro do evento na mesma transação do pedido quando ambos usam o mesmo banco | Cada destino tem sua própria posição. Um processo retoma envios pendentes. Verificar o custo de manter o histórico, em vez de apagar cada linha já enviada como em uma outbox transitória. |
| JetStream com consumidores duráveis e retenção por limites | Serviço compartilhado | Verificar que há histórico para a terceira assinatura dentro da janela de retenção. Testar também o aviso de lacuna após expiração. Se pedido e evento vivem em sistemas separados, testar a queda entre as duas escritas. |

Para as variantes persistentes, exigir que faturamento continue enquanto análise está fora, que a nova assinatura receba todos os registros ainda retidos e que a cobrança simulada só ocorra uma vez. O destino de teste deve gravar o identificador do evento e o efeito na mesma transação, com unicidade por assinatura e evento. Contar tentativas separadamente. Repetir com a deduplicação desligada para verificar se o teste realmente expõe a duplicata. Uma API externa sem idempotência não recebe essa garantia.

## Teste de adoção proposto

1. Dar a seis desenvolvedores iniciantes dois exercícios equivalentes, alternando a ordem dos kits e o domínio do exemplo. Usar a mesma linguagem nos dois lados. Comparar com Watermill SQLite em Go ou Inngest em TypeScript, conforme o SDK escolhido. Fornecer documentação e dependências em cache, sem projeto pronto. Registrar instalação a frio separadamente.
2. Medir do diretório vazio ao primeiro evento validado e processado. Depois entregar uma falha sintética com uma versão antiga do evento. Pedir que reproduzam o erro em um diretório temporário com rede bloqueada e consertem o consumidor sem alterar a posição original.
3. Simular um PR que remove um campo obrigatório usado por faturamento. Exigir que a verificação aponte o campo, a versão afetada e o responsável declarado. Aceitar uma alteração compatível de controle. Se faltar o manifesto de análise, o relatório precisa indicar cobertura incompleta. A verificação só conhece os consumidores cadastrados.
4. Repetir com agentes em sessões limpas, fixando modelo, orçamento, instruções e ambiente. Validar o resultado com testes externos ao diretório editável. Registrar tempo, chamadas, intervenções humanas e diagnósticos errados separadamente dos resultados humanos.

**Critério inicial.** Pelo menos cinco dos seis iniciantes devem concluir o primeiro evento em cinco minutos e a reprodução em mais dez, sem ajuda. A mediana do tempo total deve ser pelo menos 25% menor que a da referência. Qualquer chamada real no replay, avanço indevido de posição ou quebra conhecida aceita invalida o resultado. Esses limites são metas de produto para um piloto pequeno, sem pretensão estatística.

**Decisão sobre o motor.** Repetir a suíte de falhas com a mesma interface sobre armazenamento local e JetStream. Se o kit preservar a experiência e as garantias nos dois casos, manter o transporte substituível. Só investigar um motor distribuído próprio diante de uma limitação reproduzível, com um teste que mostre o ganho esperado.
