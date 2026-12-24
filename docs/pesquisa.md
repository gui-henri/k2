# O que dá trabalho ao usar Kafka?

Pesquisa exploratória de 11 de dezembro de 2026 • Referência técnica Apache Kafka 4.4

**A hipótese mais promissora é reduzir o tempo entre “o pedido não chegou” e uma correção verificável.** Esse percurso exige relacionar contrato, publicação, consumidor, efeito externo e posição de leitura. Podemos testá-lo antes de investir em replicação.

Esta seleção combina documentação, relatos de engenharia e dúvidas públicas. Ela identifica modos de falha e decisões de produto. Não há amostra representativa para estimar frequência, RAM típica ou preferência de equipes pequenas. Os relatos de grandes operadores ajudam a desenhar testes de falha, mas a prioridade abaixo é nossa aposta para equipes pequenas. As propostas são critérios de produto ainda a validar.

## Contra o que comparar

O [Kafka 4.4 em Docker](https://kafka.apache.org/44/getting-started/docker/) já inicia localmente com `docker run -p 9092:9092 apache/kafka:4.4.0`. O [Kafka 4.x usa KRaft](https://kafka.apache.org/44/getting-started/upgrade/) sem exigir ZooKeeper. O [protocolo incremental de consumo](https://kafka.apache.org/44/operations/consumer-rebalance-protocol/) está estável desde 4.0 e requer adesão pelo cliente na configuração documentada para 4.4. As [filas com share groups](https://kafka.apache.org/blog/2026/01/14/apache-kafka-4.2.0-release-announcement/) estão prontas para produção desde 4.2. A [versão 4.4](https://kafka.apache.org/blog/2026/10/22/apache-kafka-4.4.0-release-announcement/) acrescentou filas de falhas para esses grupos com `share.version=2`. Isso não ativa uma política de falhas universal para todo consumidor.

Portanto, um comando de inicialização ou uma fila de falhas, isoladamente, têm pouco valor como diferencial. A oportunidade é entregar uma aplicação testável com histórico local, contrato verificável e recuperação compreensível.

## Dores e provas de aceitação propostas

| Prioridade | Evidência | Experimento que deve passar |
| --- | --- | --- |
| 1. Repetição de efeitos | O [desenho do Kafka](https://kafka.apache.org/44/design/design/) explica o limite das transações ao gravar fora do Kafka. Cair depois da cobrança e antes de salvar o progresso permite nova tentativa. | Matar o consumidor nessa janela. Mostrar duas tentativas com o mesmo identificador. No destino de teste, uma restrição de unicidade gravada junto do efeito deve deixar apenas uma cobrança. Repetir sem a proteção para expor o risco. |
| 2. Mudanças entre times | A [Grab](https://engineering.grab.com/rethinking-streaming-processing-data-exploration) relata dificuldade em descobrir alterações em streams de outras equipes e [descreve testes semânticos](https://engineering.grab.com/real-time-data-quality-monitoring) além dos tipos. | No PR de vendas, remover um campo usado por fiscal. Informar campo, versões, time e teste que falhou. Depois trocar centavos por reais mantendo o tipo. O segundo erro exige uma regra explícita ou revisão de domínio. |
| 3. Evento inválido | [Dúvida de consumidor](https://stackoverflow.com/questions/35991849/how-does-should-kafka-consumer-cope-with-poison-messages) sobre desserialização mostra a ambiguidade entre insistir e pular. É um relato antigo, anterior às novas filas. | Recusar dados inválidos na entrada. Para erro no processamento, limitar tentativas, exibir motivo e preservar o evento. Se houver requisito de ordem, bloquear o trecho afetado e explicar por quê. Permitir simular a correção sem alterar o progresso real. |
| 4. Rede local | [Exemplo de Docker Compose](https://stackoverflow.com/questions/61243141/kafka-docker-compose-external-connection) mostra como o endereço inicial pode responder enquanto o endereço anunciado ao cliente é inalcançável. | A primeira execução embutida não abre portas. No modo remoto, executar diagnóstico a partir do ambiente do cliente e distinguir resolução de nome, conexão e autorização. |
| 5. Consumidor parado ou ocioso | A [Cloudflare](https://blog.cloudflare.com/intelligent-automatic-restarts-for-unhealthy-kafka-consumers/) descreve uma checagem própria que observava partições já transferidas, provocando reinícios em cadeia. | Com a fila vazia, sinalizar ociosidade. Com trabalho pendente, mostrar último avanço e idade do evento mais antigo. Ao transferir responsabilidade, o antigo dono deixa de contar para a saúde daquela partição. Nenhum reinício automático baseado só em atraso. |
| 6. Operação distribuída | A [documentação KRaft](https://kafka.apache.org/44/operations/kraft/) distingue o processo combinado para uso simples dos papéis isolados recomendados em ambientes críticos. | Exibir quantas cópias duráveis existem e o que uma queda perde. Separar “mais consumidores” de “mais cópias”. Antes de prometer tolerância a uma falha, isolar o líder e conferir os registros confirmados após recuperação. |

## Teste decisivo para o desenho sem broker

Publicar três pedidos enquanto o serviço fiscal está desligado. Reiniciar o produtor, subir o fiscal e adicionar um segundo consumidor de auditoria que deve ler desde o início.

- Uma chamada HTTP direta sem persistência precisa recusar o pedido ou arriscar perda enquanto o fiscal estiver fora. Se houver nova tentativa após timeout, pode duplicar o efeito.
- Uma tabela de saída transacional junto ao pedido permite recuperar o envio. Apagar a linha após a entrega elimina a fonte de replay para auditoria.
- Um histórico retido com uma posição por consumidor satisfaz os dois leitores, ao custo de administrar espaço e expiração. A função serverless pode processar o evento, mas a promessa de recuperação depende de onde o histórico fica.

Escolher a opção mais simples que cumpra a promessa feita ao usuário. Para o caso de uma tarefa descartável, o histórico talvez seja desnecessário. Para streaming com replay, a fronteira decisiva é quem persiste o evento antes de confirmar sucesso.

## Como tentar refutar a aposta

Recrutar cinco duplas de desenvolvedores com pouca experiência em streaming. Alternar a ordem dos testes. Usar a mesma aplicação de pedidos com Kafka local e cliente idiomático, uma tabela SQL com leitura periódica e o kit. Dar a cada opção exemplos equivalentes e registrar separadamente instalação fria, primeiro evento, primeira recuperação e mudança de contrato. Repetir com um agente em sessão limpa, mesma tarefa e mesmo limite de tempo.

Contar minutos, intervenções humanas, comandos manuais, eventos perdidos e efeitos repetidos. Conferir o estado final por uma consulta independente. Comparar memória de toda a aplicação e infraestrutura na mesma carga e com garantias equivalentes. Distinguir processo único de cluster replicado. A amostra pequena serve para observar obstáculos.

**Critério proposto para continuar** — quatro das cinco duplas conseguem recuperar a falha sem ajuda, sem perda ou cobrança duplicada, com mediana de recuperação menor que a das duas alternativas. Se o ganho vier só do diagnóstico e dos contratos, testar entregar o kit por cima dos transportes existentes antes de criar um broker distribuído próprio.
