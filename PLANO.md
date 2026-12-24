# Diário e próximos ciclos

## C0 · Laboratório local

Decisões provisórias do coordenador. Node 24 com TypeScript para testar a ergonomia e SQLite para isolar a hipótese do produto. Sem escolha definitiva de linguagem do motor, protocolo ou nome comercial. Público inicial proposto de equipes pequenas com aplicações TypeScript, dois serviços e um banco já existente.

Pesquisa e alternativas em docs. Implementação e testes de motor em agentes separados. Revisão independente encontrou gerador confirmado sem execução, campo obrigatório não enumerável perdido e tipo união incorreto. Correções com testes em test/kit.test.mjs e types.mts. Falha simulada de worker em test/direct.test.mjs. O comando de impacto ainda exige um manifesto manual. Git local não pôde ser inicializado por restrição de escrita em .git. CI preparada, sem execução remota.

O revisor confirmou as três correções. Adicionamos validação de equipe em branco ao analisador. A comparação de histórico considera apenas a versão anterior declarada. Resultado local em Node 24.7 e TypeScript 5.9.2 com 11 testes aprovados e 5 mutações detectadas.

## C1 · Falha reproduzível sem efeitos reais

Hipótese refutável. Após a mesma falha, duas tentativas geram duas cobranças no controle e uma no destino idempotente. Se mudar um byte da origem, vazar conteúdo inesperado, variar o resultado ou for necessário programar o cenário para repeti-lo, o ciclo falhou. O escopo é um único pedido sintético com simuladores internos. O motor permanece inalterado.

Responsáveis. Experiência em docs/replay.md, implementação em replay.mjs, confiabilidade em test/replay.test.mjs e matriz README, coordenação na CLI, fixtures, verificação e integração. Revisão independente de todos os arquivos do C1.

História. Um agente recebe o identificador de um pedido sintético com falha. Precisa gerar um teste reproduzível e validar a correção sem executar cobranças nem tocar no cursor original.

- Experiência desenha a saída JSON com código, contrato, grupo, posição e próximo comando. Aceite sem editar código de infraestrutura.
- Confiabilidade injeta queda depois do efeito e antes da confirmação. Escreve teste com destino falso que deduplica por evento e operação, e cenário de controle com destino que duplica.
- Implementação cria um exportador de fixture sintética, banco temporário e portas de efeito substituíveis. Não trate mocks como sandbox para código arbitrário. Recuse executar código desconhecido.
- Revisão verifica ausência de rede e segredos, imutabilidade do arquivo de origem e falha fechada sem destino simulado. Dois replays geram mesmo resultado. Adicione uma mutação que troca o destino falso por um sentinela que falha.
- Saída de produto. Demonstrar que a mesma fixture passa após correção sem avançar o grupo real. Medir tempo e passos. Decidir se o fluxo justifica teste com desenvolvedores.

### Resultado C1 · concluído no laboratório

Controle e destino idempotente receberam duas tentativas, com dois e um efeitos simulados, respectivamente. A CLI ausente foi confirmada em teste antes da implementação. O teste de integração confirmou SHA-256 inalterado da base e da fixture, conferiu o cursor ao reabrir e rejeitou entradas com campos inesperados. O comando de exportação descobre o primeiro pendente ou exige o ID solicitado. Cada JSON em examples/regressions vira um teste. Revisão independente sem bloqueios após esclarecer no JSON que o comando de regressão só testa casos salvos.

Verificação local com 17 testes verdes, tipos, lint e oito mutações detectadas, incluindo destino sentinela, perda da deduplicação e ID ignorado. Mediana 146 ms em sete execuções da demo. Sem estudo com usuários. Git segue indisponível por restrição em .git. Nenhuma publicação ou CI remota.

Limites. Um único formato sintético, exceção injetada e destino em memória. A queda real do subprocesso continua coberta pelo teste do motor no C0. Não há rastreamento da causa original nem garantia de idempotência após reiniciar o destino. O lint limita imports conhecidos, sem pretensão de isolar código hostil.

Decisão. O exemplo já serve a um teste exploratório de compreensão de tentativas e efeitos. Antes do piloto completo, generalizar contratos no C2. Próxima ação é fazer dois serviços fictícios declararem o que produzem e consomem e verificar uma troca de centavos para reais em que o tipo continua numérico.

## C2 · Contratos entre serviços

Hipótese. Para o mesmo pedido de R$ 42, o verificador deve bloquear tanto a troca declarada de unidade quanto o envio de 42 no lugar de 4200 sem mudança do tipo declarado. Deve nomear financeiro, preservar estoque, apontar o par de versões e sugerir migração. Um campo adicional compatível deve passar. O inventário sem projeção e uma versão antiga ainda em uso não podem ficar invisíveis.

Responsáveis. Implementação de análise em contracts.mjs, testes independentes em test/contracts.test.mjs e matriz README, experiência em docs/contracts.md, coordenação em exemplos, CLI, geração de tipos e integração com check. Revisão por agente independente. Motor e replay permanecem inalterados. Riscos principais são confiar em amostras desatualizadas, confundir número com unidade e publicar dados de amostra no manifesto.

### Resultado C2 · concluído no laboratório

O teste independente começou vermelho com módulo ausente. O cenário com mudança declarada produziu UNIT_MISMATCH e a troca silenciosa de 4200 por 42 produziu EXAMPLE_MISMATCH. Apenas financeiro v1 foi atingido pelo produtor v2. Manter os campos antigos enquanto o produtor novo acrescenta amountReais passou. Exigir esse novo campo cedo demais foi bloqueado. O verificador também rejeitou equipes sem projeção e projeções ausentes do inventário.

A revisão independente reproduziu TS2322 entre duas declarações equivalentes que usavam símbolos únicos locais. Marcas estruturais corrigiram o problema. O compilador agora testa duas cópias do arquivo e rejeita unidades indevidas. A revisão final não encontrou bloqueios. O teste do produtor v2 confirmou o evento gravado pelo SDK em SQLite. O manifesto não contém valores das amostras.

Verificação local em Node 24.7 e TypeScript 5.9.2 com 27 testes aprovados, lint e 13 mutações detectadas. A demonstração levou 102 ms de mediana em sete processos. Não houve estudo de usabilidade, execução remota de CI ou criação de branch. A inicialização Git ainda falhou por restrição de escrita em .git.

Decisão. Manter o verificador como experimento separado do SDK. Só há garantia para versões e expectativas informadas. Os repositórios são diretórios simulados. Falta automatizar a coleta de versões em produção e incluir o histórico retido antes de remover campos. Não há inferência automática de intenção.

Próxima ação C3. Usar o mesmo pedido sintético para medir o que ocorre se o worker desligar, se a resposta se perder após a cobrança e se o produtor cair entre a gravação de negócio e a publicação. Comparar entrega direta, outbox transacional e log local. Registrar tentativas, efeitos, eventos aceitos perdidos e tempo de recuperação.

## C3 · Entrega sem broker dedicado

Hipótese. No mesmo SQLite, uma outbox transacional elimina pedidos confirmados sem obrigação de entrega após queda entre as gravações. Um log separado ainda pode deixar pedidos órfãos. Nenhuma estratégia isolada impede uma segunda cobrança se a primeira resposta se perder. A hipótese falha se houver perda após aceite durável ou se a fila lotada gravar o pedido recusado.

Responsáveis. Persistência em lab/store.mjs e worker em lab/worker.mjs por implementadores distintos. Confiabilidade em test/delivery.test.mjs e matriz README. Experiência em docs/entrega.md. Coordenação na CLI, teste da matriz, medição, mutações e integração. Revisão independente. Um produtor, um dispatcher, um destino sintético local, diretório descartável por cenário. Sem alteração do motor. Medir separadamente pedido salvo, publicação aceita, efeito e confirmação. Comparar recuperação e efeitos após reinício sem confundir recusa com perda.

Extensão do experimento. A queda entre as gravações motivou testar uma quarta estratégia, journal. Mesma transação da outbox, histórico mantido e cursor independente para auditoria tardia. A hipótese é que a auditoria recupera os eventos sem alterar o cursor financeiro. Limite de três pendências do financeiro, sem limite de histórico. Mesmos responsáveis e cenários.

### Resultado C3 · concluído no laboratório

Em 32 combinações nenhuma publicação aceita ficou sem efeito ao final. A comparação por pedido mostrou a diferença que a métrica de aceite sozinha esconde. Na queda entre gravações, direto e log separado deixaram uma venda sem evento cada. Outbox e journal reverteram o pedido. Após commit, os três modos persistentes retomaram a entrega. Sem deduplicação, as quatro estratégias duplicaram a cobrança na perda da resposta. Sob saturação, os três modos persistentes recusaram duas vendas antes de gravá-las e entregaram as outras três. Os resultados por ID e tempos estão em docs/delivery-results.json.

Testes de API e CLI começaram vermelhos. A revisão independente corrigiu a expectativa de pendência após a queda entre gravações no log e separou a contagem de aceite da leitura de recuperação. O teste compara os IDs de pedido, aceite e efeito. Revisão final sem bloqueios. 40 testes aprovados, tipos e lint verdes e 18 mutações detectadas. O Git permanece indisponível por restrição em .git. Sem CI remota ou benchmark de nuvem.

Decisão provisória. Levar o histórico transacional ao piloto local, mantendo outbox como referência para trabalho descartável após entrega. Preservar o SDK atual até validar a ergonomia da transação com negócio. A implementação C3 ainda fixa pedido, valor e grupo de controle, sem retenção e com um produtor e um dispatcher sequenciais. Não estender as medições a serviços distribuídos.

Próximo ciclo C4. Preparar uma API mínima para salvar pedido e evento na mesma transação, uma experiência de consumo e uma tarefa de recuperação executável em ambiente limpo. Separar ensaios automatizados dos tempos coletados com desenvolvedores reais. Não atribuir resultados a participantes sem piloto.

## C4 · Primeira aplicação com a SDK

Hipótese. Um desenvolvedor consegue publicar o primeiro evento em cinco minutos e identificar o consumidor parado, retomar o mesmo evento e explicar o risco de repetição. O ensaio automatizado valida apenas a mecânica. O tempo de compreensão exige participantes.

Aceite técnico. Aplicação executável em pasta limpa com Node 24.7, transação de pedido e evento, tipos inferidos, inicialização automática do histórico, nova tentativa com dados intactos, diagnóstico somente leitura, reinício sem perda e recibo idempotente. Bloqueiam o ciclo confirmação prematura, vazamento de payload, escrita parcial ou falha na verificação. Apenas um consumidor ativo por grupo e um banco local. O C3 permanece como comparação.

Responsáveis. Persistência em journal.mjs, confiabilidade em test/sdk.test.mjs e tabela README, experiência em docs/piloto.md, aplicação em examples/shop.mjs, coordenação na fachada sdk.mts, CLI, testes de integração e check. Revisão independente antes de fechar. Não executar recrutamento ou serviços externos.

### Resultado C4 · aceite técnico concluído

O ensaio da loja usa um pedido sintético e perde a resposta depois de gravar o recibo. Três tentativas deixaram um recibo e o evento 1 pendente no financeiro. Ao reabrir, a quarta tentativa confirmou o mesmo ID sem duplicar o efeito. O diagnóstico preservou os bytes da base. O teste em subprocesso também verificou queda antes do commit e durante o consumo.

Os testes começaram vermelhos com CLI ausente e falha simulada antes do recibo. A revisão e a confiabilidade reproduziram quatro problemas. O diagnóstico agora rejeita esquemas incompatíveis, o consumidor recebe apenas a projeção declarada, uma transação assíncrona inválida não deixa rejeição sem tratamento e um recibo divergente bloqueia a confirmação. O revisor independente aprovou as correções após rodar os 15 testes de SDK e CLI.

Verificação local com Node 24.7.0 e TypeScript 5.9.2. Tipos e lint aprovados, 55 testes passaram e 24 mutações foram detectadas. Sem repositório Git ou CI remota. Os cinco comandos em três rodadas automatizadas tiveram mediana de 1.886 ms. O roteiro e os tempos estão em docs/piloto.md. Nenhuma pessoa foi avaliada.

Decisão. Manter a SDK experimental separada de Log. A exclusão de consumo simultâneo cobre uma instância. Entre processos cabe à aplicação limitar os consumidores. O diagnóstico lista apenas grupos que tentaram ler e não comprova que o processo parou. Nomes de tópicos e grupos são públicos e a deduplicação do recibo só vale no banco local.

Próxima ação C4. Preparar a tarefa B do piloto com contratos legado e atual em uma origem fechada, leitor incompatível, cópia descartável e verificação independente de IDs, valores, efeitos e hash. A perda simulada de resposta não cobre migração de contrato. A hipótese de cinco minutos aguarda piloto humano. Não recrutar ou publicar sem autorização.

## C4B · Recuperação de contrato legado

História. O financeiro adotou centavos e parou no primeiro pagamento com valorCentavos. Hipótese refutável. Um leitor compatível consegue processar os IDs 1 e 2 em ordem, preservar 4200 e 1550 centavos e manter um efeito por evento mesmo ao perder a primeira resposta. A origem fechada deve conservar o SHA-256 e os dois pendentes. Falha se houver perda, avanço da origem, ambiguidade aceita, dado do pedido na saída ou alteração de unidade.

Implementação em examples/recovery.mjs, confiabilidade em test/recovery.test.mjs, experiência em docs/piloto.md e revisão independente. Coordenação em scripts/recovery.mjs, check, README e plano. Só dados gerados no ensaio, cópia privada temporária, destino SQLite falso. Sem rede, entrada de bancos externos ou mudança do motor. Aceite com erro real no contrato antigo, conferência SQL independente, reinício, mutações e execução em pasta limpa.

### Resultado C4B · ensaio técnico aprovado

O leitor atual parou no ID 1 sem efeitos e com dois pendentes. Na cópia, o leitor compatível repetiu o primeiro ID após a resposta perdida e processou o segundo. Tentativas [1,1,2], efeitos [1,2], total de 5750 centavos. O verificador conferiu os pagamentos por ID, o histórico, o cursor e o hash da origem. Uma indisponibilidade no segundo efeito deixou o cursor em 1. Outro processo retomou só o segundo pagamento.

A CLI e o módulo ausentes produziram quatro falhas iniciais. A suíte final passou com 60 testes, lint, TypeScript 5.9.2 e 27 mutações detectadas, incluindo conversão indevida, remoção da perda de resposta e aceitação de formato ambíguo. Revisão independente aprovada em pasta limpa. Cinco execuções locais do comando em processos Node 24.7.0 levaram 429, 356, 331, 313 e 323 ms, mediana 331 ms incluindo inicialização, com verificação do projeto em paralelo. Sem participantes, Git ou CI remota.

Decisão. Manter o adaptador no exemplo. Ele conhece dois formatos e a reprodução depende do texto do TypeError. Não há migração automática de contratos. Próxima ação local antes do piloto humano é separar o material entregue ao participante da solução e do verificador do observador e automatizar a preparação dos três casos da tarefa C. Recrutamento e publicação continuam pendentes de autorização.

## C4C · Preparação do piloto

Hipótese. Um observador prepara A, B e C em uma pasta nova com um comando, entrega cada etapa isoladamente e confere a recuperação sem executar código do participante. Falha se houver gabarito nos cartões, alteração de pasta existente, escape de dados, origem adulterada aceita ou confusão entre quebra conhecida, inventário incompleto e mudança compatível.

Aceite. A começa com app vazio e SDK local. B começa bloqueada no primeiro pedido e termina com duas confirmações e dois efeitos na cópia. C tem três casos numerados e decisões conferidas independentemente. O observador guarda as referências fora das etapas. Implementação em examples/pilot.mjs, experiência em docs/cards e docs/piloto.md, confiabilidade em test/pilot.test.mjs. Coordenação em scripts/pilot.mjs, verificador SQL compartilhado, README e check. Revisão independente. Sem mudança do motor, rede ou recrutamento.

### Resultado C4C · preparação aprovada

Um comando prepara três cartões independentes. A inclui uma referência de API sem solução. B reproduz o bloqueio no leitor fornecido. Em C, 01 preserva compatibilidade, 02 omite a projeção de estoque e 03 remove amount em pagamentos v2, afetando financeiro v1. O observador mantém observer.json separado e confere a recuperação e os nove JSONs em um segundo comando. Não há execução automática do código entregue.

Quatro testes vermelhos antes da CLI. A revisão reproduziu aprovação indevida de uma cópia com application_id inválido. A guarda e a regressão foram reavaliadas e aprovadas. Em Node 24.7 e TypeScript 5.9.2, 66 testes, lint, tipos e 31 mutações passaram. Três processos de preparação levaram 344, 309 e 376 ms e as verificações iniciais levaram 233, 219 e 214 ms, incluindo inicialização com o check em paralelo. Sem Git ou CI remota.

Limites. Não há isolamento automático das pastas ou da rede. O observador controla o acesso e avalia A, as explicações em B e as decisões de C. A ordem dos casos é fixa. Os tempos automatizados não validam a meta de cinco minutos.

Próxima ação. Piloto humano aguarda autorização para recrutamento. Em paralelo, o próximo trabalho técnico desbloqueado é definir a suíte de conformidade do C5 e registrar a referência local de ordenação, reentrega, reinício e indisponibilidade antes do adaptador JetStream. Não introduzir custo, serviço externo ou publicação sem autorização.

## C5 · Log próprio em Go

Direção aprovada na conversa. Kafka e JetStream passam a referências de comparação. A experiência em Go fica isolada da SDK SQLite. Hipótese. Com um escritor exclusivo, após queda do processo todo append confirmado por Sync deve continuar legível no mesmo offset. Abertura recupera cauda parcial reconhecível e recusa corrupção detectada em registro completo. Testar reinício abrupto, exclusão, ordem, CRC32C e limites. Não generalizar para perda de energia ou perda física da cauda já confirmada. Implementação e testes independentes em broker/store, experiência em docs/broker.md, revisão separada, coordenação em integração, medições e check.

### Resultado C5 · aprovado no laboratório

A suíte começou sem implementação. O teste de queda de processo preservou o registro confirmado. Os 29 cortes parciais do segundo registro preservaram o primeiro. Abertura recusou alterações individuais dos 59 bytes e offset duplicado mesmo com CRC de cabeçalho recalculado. Revisão independente aprovou a hipótese local. Escrita síncrona de 256 bytes mediu entre 399,4 e 1.228 eventos/s em três rodadas de 200 registros, mediana de 882,7. Veja docs/broker.md. Não extrapolar para tráfego TCP ou comparar com lotes SQLite.

Dívida. Índice denso em memória e varredura integral ao reiniciar. Sem rotação ou retenção. Cada publicação exige um Sync. Um arquivo por fluxo e um escritor cooperativo. A recuperação de escrita parcial não protege contra perda física de bytes já confirmados.

## C6 · Cliente e servidor TCP com Protobuf

Hipótese. Dois processos locais podem publicar e reler bytes após reinício sem compartilhar o arquivo com o cliente. Frame truncado ou inválido não pode publicar. Publicação só responde após o append do C5. Um fluxo por arquivo, offsets explícitos a partir de 1, sem confirmação de consumo ou retry implícito. Sem rede externa. Protobuf gerado substitui um codec manual para interoperabilidade ao custo de um módulo Go. Go e Node continuam independentes em execução.

Responsáveis. Transporte em broker/wire, testes independentes em broker/wire e broker/server, experiência em docs/broker.md. Coordenação em contrato, cliente, servidor, comandos, medições, integração e mutações. Revisão independente dos dois ciclos. Não alterar a SDK ou iniciar serviços permanentes.

### Resultado C6 · aprovado em loopback

A demonstração publicou por TCP, encerrou o processo do servidor após a resposta, abriu o mesmo log em outro processo e conferiu os bytes da posição 1 e o fim na posição 2. A suíte testou fragmentação, entradas inválidas, indisponibilidade, respostas com ID divergente e ausência de retry ao perder a conexão. A revisão independente aprovou o escopo da CLI local. O check integrado passou com 66 testes Node, 17 testes e um exemplo em Go, vet, tipos, lint, 31 mutações JS/TS e sete em Go. Windows amd64, Go 1.26.4, Node 24.7 e TypeScript 5.9.2. Git indisponível, sem CI remota ou serviços externos.

Decisão. Manter Protobuf no protocolo e bytes opacos no arquivo. Um comando executa o ensaio automático. No manual, servidor, publicação e leitura envolvem três comandos e dois terminais. Os conceitos principais são endereço, arquivo e offset. A SDK SQLite continua separada, sem promessa de atomicidade entre o banco e o broker. Nenhuma medição humana. Não há autenticação, replicação, deduplicação ou progresso durável do leitor no servidor.

Próxima ação C7. Gerar o cliente TypeScript e testar interoperabilidade nos dois sentidos, inclusive IDs de 64 bits, frames fragmentados, erros e resposta perdida. Manter a publicação assíncrona e separar resultado incerto de recusa. A etapa de JetStream prevista no C4C foi substituída pela comparação posterior.

## C6.1 · Onde o log gasta tempo

Hipótese. Se o custo dominante da escrita individual for a sincronização, remover Sync apenas em teste reduzirá o tempo de WriteAt de registros prontos e o tempo de Append com codificação. Medir também checksum, alocação com cópia e mutex sem disputa. Registrar dispersão e distinguir eventos de operações. Nunca expor opção sem Sync ao produtor. Experiência em broker/store/cost_test.go, coordenação no ensaio do caminho completo e na comparação com o ZIP C6. Sem alterar o motor nesta medição.

## C6.2 · Lotes e confirmação compartilhada

Hipótese. Cem eventos válidos podem compartilhar uma escrita e um Sync, com ganho de vazão sobre o individual e sem confirmar cedo. Publicações concorrentes acumuladas durante uma gravação devem compartilhar a sincronização seguinte sem espera artificial. Preservar bytes e offsets do C6. Rejeitar lotes inválidos antes de gravar. Em erro de escrita ou Sync, não confirmar nenhuma chamada afetada. Uma queda pode persistir parte do lote ainda não confirmado. Lote não oferece atomicidade transacional.

Implementação em broker/store/log.go. Confiabilidade em batch_test.go e sync_test.go. Coordenação nos experimentos, documentação, mutações e check. Revisão independente dos dois ciclos. Aceite com reinício, falha de Sync, pressão concorrente, leitura, fechamento e regressões. Sem mudar o protocolo de rede, SQLite ou a SDK. C6.3 e C6.4 precedem o C7 conforme a repriorização de desempenho.

### Resultado C6.1 e C6.2

O C6 original em três rodadas de 500 eventos teve mediana de 1.178 eventos/s. O ensaio novo isolou a escrita de 280 bytes prontos em 5,6 µs por operação e a escrita seguida de Sync em 781,5 µs. O teste inicial de lote falhou porque AppendBatch ainda não existia. A primeira implementação alocava 105 vezes por lote de 100. Preencher o cabeçalho no buffer final e dispensar a fila no caminho sem disputa reduziu a mediana a uma alocação por lote.

Em cinco rodadas, o log com Sync alcançou medianas de 1.189 eventos/s no individual e 109.046 no lote de 100 já formado. O agrupamento de 16 produtores locais usou 62 sincronizações para 500 publicações na mediana. O TCP local entregou 1.038 eventos/s com um cliente e 7.241 com 16, com p95 de 1,55 e 3,01 ms. As medições completas estão em docs/commit-results.json e o método em docs/desempenho.md. Variação de carga e resolução do relógio impedem atribuir as pequenas diferenças ao código.

Revisão independente aprovada, incluindo inspeção final da otimização e dos testes de falha compartilhada e fila cheia. Sem cgo local para o detector de corridas, incluído no fluxo Linux de CI. Sem repositório Git ou CI remota executada. Decisão de manter Sync obrigatório e agrupar somente chamadas que já estão esperando. A API local recebe até 1.000 eventos e 1 MiB de payload por lote. Sem atomicidade após queda.

Próxima ação C6.3. Enviar lotes explícitos por TCP com operação Protobuf compatível e limitar solicitações em trânsito. Comparar latência incluindo a formação do lote e reproduzir resposta perdida antes de habilitar retry. C6.4 compara alternativas sob garantias equivalentes.

## C6.3 · Lotes no TCP e janela por conexão

Hipótese. Um produtor local consegue confirmar 50 mil eventos/s em lotes prontos de 100 eventos de 256 bytes, com Sync obrigatório. Medir também o custo de formar o lote e se uma janela maior melhora a vazão. Testar janelas 1 e 8, mantendo o limite configurável de 1 a 16. Aceite funcional independente da meta de desempenho. O servidor preserva ordem por conexão, valida o lote inteiro antes da gravação e responde com primeiro offset e quantidade. Resposta perdida ou incompatível deixa publicações enviadas em estado incerto. Sem retry automático, sem mudança no log e sem promessa de lote atômico.

Cliente em broker/client/client.go, testes independentes em broker/client/pipeline_test.go e broker/server/batch_test.go, experiência em broker/client/transport_test.go. Coordenação no schema, servidor, demonstração, medição, check e documentação. Revisão independente. Preservar clientes antigos, impedir confirmação prematura, limitar requisições em trânsito e liberar chamadas bloqueadas ao fechar.

### Resultado C6.3 · aprovado no laboratório

A ausência da operação de lote e do cliente com janela foi confirmada antes da implementação. A nova operação acrescenta Batch e count ao Protobuf v1. Dial continua com janela 1. O cliente aceita de 1 a 16 chamadas em trânsito e bloqueia o excedente no produtor. A demonstração confirmou o lote e conferiu os 100 registros em outro processo após reinício. Os binários C6.2 e C6.3 publicaram e leram registros individuais nos dois sentidos. Quando o destino persistiu e a resposta foi descartada, o cliente reportou OUTCOME_UNKNOWN sem reenviar. A reabertura mostrou os dois registros uma única vez.

Cinco rodadas com lotes prontos de 100 e janela 8 deram mediana de 71.569 eventos/s e p95 mediano de 16,25 ms. Três passaram de 50 mil. No controle com seis pares alternados, a janela 8 venceu em vazão nos seis e passou de 50 mil em cinco. A espera simulada para formar lotes reduziu a mediana na janela 1 de 27.658 para 12.451 eventos/s. Evidências e método em docs/desempenho.md. Manter o padrão em 1 e oferecer 8 para testes de vazão. Sem promessa de desempenho sustentado.

Revisão independente aprovada para pares locais confiáveis. O check passou com tipos, lint, vet, 66 testes Node, 38 testes e exemplos Go, 31 mutações JS/TS e 15 Go. Sem Git, detector de corridas local ou CI remota. O limite de itens é verificado após a decodificação e a janela não limita goroutines aguardando admissão. Não expor o broker fora de loopback.

Próximo ciclo C6.4. Definir carga e política de persistência equivalentes para comparar o broker com SQLite e JetStream, registrando separadamente a confirmação em memória, em disco e por quórum. Medir por intervalos mais longos e com carga controlada antes de tirar conclusões sobre capacidade.

## C6.4 · Comparação local

Executar sem subagentes por solicitação de Guilherme. Um produtor sequencial, 256 bytes, lotes prontos de 1 ou 100, três rodadas de três segundos por cenário, ordem alternada. Comparar o log K2 direto, o K2 com TCP e SQLite local WAL/FULL com statement reutilizado. Medir confirmação por operação e verificar cada registro após fechar e reabrir. Setup e leitura fora do cronômetro. O SQLite desta referência usa apenas chave primária e BLOB, sem SDK, tópico ou índice adicional.

JetStream não disponível no PATH ou cache. A resolução DNS do GitHub falhou ao tentar obter o binário oficial. Registrar ausência sem substituí-la por números de outros ambientes. Sem revisão independente neste ciclo. Riscos da comparação são variação do disco, linguagens diferentes e caminho TCP somente no K2. Não inferir resistência a falha elétrica a partir de teste de reabertura.

### Resultado C6.4 · comparação parcial

Sem subagentes conforme solicitado. Os 18 ensaios verificaram todos os eventos depois de fechar e reabrir. Com 256 bytes, as medianas individuais foram K2 direto 287/s, SQLite WAL/FULL 688/s e K2 TCP 213/s. Em lotes de 100 foram 60.393/s, 17.497/s e 24.524/s. Os intervalos e percentis estão em docs/comparacao.md e as rodadas em docs/comparison-results.json. Variação elevada impede estimar capacidade sustentada ou declarar vencedor geral.

JetStream não executado. Sem binário local, a consulta à API oficial do GitHub falhou por DNS. Nenhum número estimado foi usado. Não foi possível completar a comparação dos três produtos. CPU e memória residente não foram medidos. O SQLite é uma referência otimizada sem SDK, com BLOB e chave primária. Os caminhos usam linguagens e overheads distintos.

O check integrado terminou com sucesso. Tipos, lint, vet, 66 testes Node, 38 testes e exemplos Go e 46 mutações detectadas. Os 18 ensaios conferiram 1.059.809 eventos ao reabrir os arquivos.

Decisão. Preservar o experimento reproduzível e obter o binário do NATS antes de concluir a comparação. Verificar sync_interval na versão instalada. Em paralelo pode avançar o C7 com os contratos de rede atuais. Revisão independente dispensada a pedido neste ciclo, permanece pendente. Sem Git ou CI remota.

## Depois, em ordem de aprendizado

3. C4. Executar piloto de adoção de docs/alternativas.md. Separadamente, teste de recuperação em duplas de docs/pesquisa.md. Se falhar, simplificar experiência antes de distribuir.
4. C7. Cliente TypeScript para o protocolo v1 e conformidade com Go. C8. Consumo durável e replay. C9. Lotes e pressão de escrita. C10. Comparar com Kafka, JetStream e SQLite sob garantias equivalentes.

Cada ciclo termina com um exemplo executável, teste adversarial, decisão registrada e evidência revisável. A sequência pode mudar com os resultados.

## Experimento de carga após C6.4

Hipótese. Uma fila indexada por grupo, com uma linha por entrega criada pela trigger, acompanha 200 eventos/s com cinco grupos, sem perdas e com p95 de confirmação abaixo de 100 ms no host local. Medir também escrita e consultas concorrentes contra controle. O custo cresce com grupos. Comparar com captura sem entregas. Não alterar motor ou SDK. Coordenador responsável por k2-load.mjs e evidências. Usar base nova, carga limitada, dados sintéticos. Aceite inclui rollback, consumidor desligado, checagem por grupo e commits invertidos em PostgreSQL. Revisão independente pendente.

Rodada isolada com node k2-load.mjs --sqlite. 10 s/caso, WAL FULL, 4 rotinas síncronas intercaladas pelo Node, lotes de 5 com 256 bytes/linha. Aviso simulado. Controle 193,3/s, captura 199,3/s, um grupo 199,9/s e cinco grupos 198,2/s. P95 escrita em ms 2,71 / 2,55 / 2,58 / 3,44. P95 ACK 4,68 e até 13,12 ms. Cinco grupos receberam 1985 cada, 15 envios não iniciados, 0 pendências. Controle também teve atrasos. Primeira rodada com agendamento relativo e check concorrente descartada, substituída por prazos absolutos sem recuperar janelas vencidas. Rollback, reconexão e leitura antes de ACK passaram. Check do projeto saiu 0 (66 Node, 38 Go), script independente verificado à parte. Sem Git. PostgreSQL não executado (EACCES). Próxima ação no host com pg@8 e PG* definidos: node k2-load.mjs --create 10. Observar WAL do cluster inteiro. Não inferir capacidade máxima ou concorrência real de SQLite. Verificar commits invertidos, sinal nativo, leituras vazias e variação com repetições antes de ampliar carga.

## Comparação de cursores
Referência enviada pelo usuário, PostgreSQL local, 60 s. Com 5 grupos, 12.000 eventos, 60.000 ACKs, p95 máximo 12,76 ms, WAL do cluster 36.796.648 contra 4.805.040 bytes. Nenhuma pendência.
Hipótese. Com 200 eventos/s e cinco grupos, um histórico com cursor reduz WAL abaixo de 3x o controle, mantendo p95 de ACK abaixo de 20 ms, todas as janelas e entregas. Riscos de serialização, avanço prematuro, avisos perdidos e medição do cluster. Coordenador implementa k2-cursors.mjs isolado. accept_cursor testa por processo. design_review inspeciona SQL e concorrência. Aceite inclui rollback, reconexão, ordem invertida ou bloqueio do escritor, cursores persistidos, leitura vazia medida e separação entre simulação e Postgres. Só dados sintéticos, base nova. Sem mudança no motor.

Resultado em docs/cursores.md e docs/cursor-local.jsonl. Controle anterior falhou no teste novo por ausência da recuperação por cursor. Aceite SQLite passou com 2.000 envios por cenário, zero perdidos e sem pendências. Leituras por grupo 801 para 401. ACK agrupado 400 comandos contra 2.000. Revisão estática independente sem bloqueios. Grupos no mesmo processo, um sequenciador, sem atomicidade entre grupos. Check passou com 67 testes Node, 38 testes e exemplos Go e 48 mutações incluindo posição errada e congelada. Ajuste final de argumentos validado por opção inválida e teste de recuperação. Sem Git. PostgreSQL inacessível por EACCES. Próximo passo no host: node k2-cursors.mjs --create 10. Decidir apenas após comparar WAL, p95, janelas perdidas e contenção.

## Contenção do contador
Evidência do host em 10 s. tx_ 2,11x WAL, p95 máximo ACK 7,65 ms, zero perdas a 200/s. Próxima hipótese: o custo do contador por lote permanece abaixo de 5 ms p95 sob rajadas. Coordenador em k2-lock.mjs, revisão lockreview. Comparar escritas equivalentes com e sem contador sob 1, 4 e 8 clientes. Controle com sequência não garante ordem de commit. Exigir contagens e posições sem lacunas. Limitar janelas e duração, parar por atraso. Sem mexer no motor.
Revisão estática sem bloqueios, --test e sintaxe passaram. Check do projeto OK (67 Node e 38 Go). EACCES até o host. Pendente executar node k2-lock.mjs --create no host e comparar missed, reserveMs (execução mais espera) e writeMs até commit. Sem consumidores, 6 s por cenário, até 1600/s. Sem conclusão de capacidade máxima.

## PostgreSQL com triggers e transações longas

Decisão de produto do usuário. Adiar CDC via WAL. Priorizar PostgreSQL, trigger, histórico compartilhado, LISTEN/NOTIFY e cursor por grupo. Preservar o broker. O host reportou 0 envios perdidos a 1.600/s sem leitores durante 6 s. Com 8 escritores o p95 da reserva foi 7,313 a 12,992 ms, acima da meta em todas as taxas.
Hipótese. Adiar a reserva para o fim da transação reduz o atraso de um segundo pedido independente sem perder atomicidade. Comparar controle, trigger imediata e diferida, uma linha por INSERT, 0/50/100/500 ms e commit/rollback. Aceite por estado exato, posições contínuas, segunda escrita antes do fim da pausa e custo do commit medido separadamente. Risco de transferir custo para o commit, execução antecipada por SET CONSTRAINTS e custo por linha. Coordenador em k2-hold.mjs, holdtest em test/hold.test.mjs, holdreview em revisão. Não alterar motor ou configuração da instância.
Verificações offline e revisão estática sem bloqueios. Teste independente vermelho antes da implementação por arquivo ausente, sem contabilizar como mutação. Check completo saiu 0 com 69 testes Node, 38 testes e exemplos Go e 50 mutações. PostgreSQL remoto bloqueado por EACCES. Sem Git. Próximo passo no host: node k2-hold.mjs --create. Avaliar bDoneBeforeRelease, custo do COMMIT e integridade antes de escolher trigger. Método em docs/hold.md.

## Commit simultâneo e captura em lote

Resultado do host k2-hold, pausas >= 50 ms. B terminou antes da liberação em 18/18 para deferred e 0/18 para direct. Próxima hipótese: adiar a trigger mantém baixo o custo até confirmação sob commits simultâneos. Medir INSERT, COMMIT, soma sem barreira e duração da rajada em 1/4/8 conexões e lotes 1/5/100. Comparar controle, imediata por comando, imediata por linha e diferida por linha. Só controle e diferida admitem barreira após INSERT, pois as imediatas já podem reter o contador. Aceite com rollback, integridade dos dados e posições, sem envios silenciosamente perdidos. Coordenador em k2-commit.mjs e integração, commit_test em test/commit.test.mjs, commit_review em análise e revisão. Sem mudança no motor. Somente banco novo, carga limitada.
Aceite vermelho por ausência do script antes da implementação, sem contabilizar como mutação. Simulação dos 48 cenários passou. Revisão estática independente sem bloqueios. Check completo OK, 71 testes Node, 38 testes e exemplos Go, 52 mutações (inclui desrespeitar barreira e ignorar posições). Sem Git. Host PostgreSQL indisponível por EACCES. Próximo passo rodar node k2-commit.mjs --create e comparar activeMs e commitMs conforme docs/commit.md antes da decisão.

## MVP PostgreSQL 1 — primeiro evento e primeira falha

O host validou os 48 cenários de commit. Com oito escritores e lotes de 100 o p95 de COMMIT sincronizado subiu de 29,793 para 142,257 ms na diferida. Hipótese de produto: para INSERTs pequenos, uma definição tipada, uma instalação explícita e um handler bastam para integrar uma tabela existente sem modificar o produtor. Um erro após o efeito precisa ficar visível sem vazar o payload e a retomada deve reentregar a mesma posição. Manter trigger diferida por linha como hipótese inicial limitada a operações pequenas. Adiar otimização híbrida e CDC.
Responsáveis: coordenador em postgres.mts, tipos, testes locais, docs e integração; pgschema em migração e testes SQL; pgaccept em demonstração de caixa-preta; pgreview em revisão. Aceite: rollback, recusa de contrato incompatível, idempotência da instalação, notificação, progresso por grupo, bloqueio concorrente, falha e retomada com efeito idempotente. Cliente pg conectado e dedicado por worker. Um tópico por fonte. Riscos: queda na confirmação, role de banco, contenção no commit, nenhuma retenção automática. Não alterar motor SQLite ou Go, nem instalar em base existente.

Entrega MVP PG 1. postgres.mts, pg-migration.mts, exemplos orders e pg-demo, tipos, guia e scripts pg:preview, pg:demo, pg:listen, pg:status. Instalação opt-in transacional, trigger diferida, projeção explícita NOT NULL, retomada com retry e ACK por prefixo, trava por sessão, confirmação incerta tratada sem retry automático. Um cliente dedicado por listener, papel único em base de teste. Não aplicar em produção. A migração foi testada contra stub vermelho, os testes do SDK começaram com módulo ausente (não contabilizado). Três regressões reproduzidas e corrigidas: abort durante leitura, timeout na aquisição de trava e fonte mutável. Revisor independente reconfirmou correções. TypeScript e lint passaram. 86 testes Node, 38 testes/exemplos Go e 57 mutações passaram. O check usa stripTypeScriptTypes antes do --check dos mutantes TS para evitar falso erro de parser do Node 24.7. Starter testado com 15 testes locais e geração SQL. Sem Git. Banco real inacessível (EACCES), resolução npm bloqueada, execução PG pendente no host. Não foi medido tempo com usuários. Próxima ação: rodar npm run pg:demo no host com pg 8 e PG* e conferir verified. Depois testar onboarding com pessoa que não conheça o K2, sem interpretar o resultado simulado como evidência de integração.

## MVP PG 2 — contrato público entre equipes
Hipótese: Vendas pode versionar e entregar o contrato tipado a Estoque sem revelar a tabela nem instalar o SDK no pacote de contratos. Dois projetos TypeScript isolados devem compilar e consumir a mesma definição via pacote ESM local. Preservar instalações e API com fonte física, falhar antes do ACK em divergência, impedir DDL via contrato público. Comparação exata da assinatura pública e validação local dos campos, sem confiar em funções de outro pacote. Coordenador implementa e testa, teamsreview revisa. Sem mudança nas permissões, no banco, no protocolo ou nas dependências de execução. Sem publicação.
Entrega PG 2. Vendas e Estoque compilaram separadamente e instalaram o pacote @demo/sales-events 1.0.0 via npm offline. Contrato sem vínculo físico, validação local, assinatura pública projetada no SQL, instalação e consumo legado mantidos. 3 testes vermelhos antes da mudança, agora 18/18 testes PG locais, 89 testes Node no total, 38 testes e exemplos Go e mutações aprovadas incluindo contrato divergente. Revisão independente sem bloqueio. npm run teams validado no pacote. PostgreSQL real pendente. Sem Git. Próximo passo é isolar o acesso dos consumidores por tópico e grupo, com papéis de banco distintos e testes negativos.

## MVP PG 3 — isolamento de permissões no PostgreSQL

Hipótese refutável. Com papéis PostgreSQL não-superuser separados (instalador/dono do schema, produtor da tabela de negócio e consumidores por tópico e grupo), um consumidor autorizado para `(order.created, inventory)` consegue consultar status, consumir e ouvir eventos sem possuir acesso a `public.orders`, sem ler o nome físico da tabela em `meta`, sem ver ou alterar o cursor de `billing` e sem acessar um segundo tópico `payment.settled`. Um produtor com `INSERT` apenas na tabela de negócio dispara captura sem ter acesso direto ao schema `k2_order.created`. Revogar o acesso do grupo impede novas leituras e confirmações sem afetar outros grupos do mesmo papel. A hipótese falha se qualquer teste negativo ler a tabela de negócio, `meta`, outro grupo ou outro tópico, ou se uma revogação deixar avançar o cursor.

Responsáveis. Confiabilidade (subagente separado) escreve testes caixa-preta em `test/pg-isolation.test.mjs` e confirma falha antes da implementação. Coordenador implementa DDL/RLS e API de permissões em `pg-migration.mts` e `postgres.mts`, demonstração real em `examples/pg-isolation-demo.mjs`, tipos, documentação (`docs/postgres.md`, `docs/equipes.md`, `README.md`) e mutações em `scripts/check.mjs`. Revisor independente audita diff, invariantes de segurança (`SECURITY DEFINER`, `search_path`, RLS, revogação, vazamento de tabela física) e testes. Limites: não alterar motor SQLite ou broker Go, não gravar credenciais no repositório, remover papéis e bancos temporários criados no host ao encerrar os testes de isolamento.

### Resultado MVP PG 3 · aprovado localmente e validado em PostgreSQL 18.6 real

- **Testes caixa-preta red-first**: 11/11 falharam em `test/pg-isolation.test.mjs` antes da implementação e passaram sem alteração após a implementação.
- **Revisão independente**: encontrou 2 bloqueadores reais (`pg_has_role(..., 'MEMBER')` ignorando `NOINHERIT`/`INHERIT FALSE` no PostgreSQL 16+, e possibilidade de `revokeConsumer` revogar o próprio `current_user`/dono do schema travando `capture()`) e 4 pontos importantes (revogação parcial em `listen` ocioso antes do handler, corrida `grant`/`revoke` sob `READ COMMITTED`, divergência na documentação sobre compatibilidade de DDL e 6 mutações adicionais). Todos corrigidos, cobertos por `test/pg-isolation-regressions.test.mjs`, validados no PostgreSQL 18.6 real e **reavaliados e aprovados** pelo revisor independente.
- **Validação em PostgreSQL 18.6 real**:
  - `npm run pg:demo` (MVP PG 1/2 + compatibilidade de papel único) passou com `verified: true`.
  - `npm run pg:isolation` criou banco descartável e 4 papéis não-superuser/sem `BYPASSRLS` (dono, produtor e 2 consumidores), validou `WITH INHERIT FALSE, SET FALSE`, bloqueio de auto-revogação do dono, captura pelo produtor sem acesso ao schema `k2_*`, recusa `42501` em tabelas de negócio (`public.orders`, `public.payments`), `meta`, outro tópico, escrita em `events`/`head` e `DELETE` em `progress`, isolamento RLS em `progress`/`consumers`, revogação parcial em `listen` (RLS -> `CURSOR_CONFLICT` e em repouso -> `PERMISSION_DENIED` com 0 execuções de handler), revogação total (ACL -> `PERMISSION_DENIED` e limpeza de `USAGE`), e limpeza automática verificada (`leakedIsoDbs: 0`, `leakedIsoRoles: 0`).
- **Verificação integrada (`node scripts/check.mjs`)**: TypeScript 5.9.2 OK, Lint OK, **103 testes Node** aprovados (32 de PostgreSQL), **38 testes/exemplos Go** e `go vet` aprovados, **73 mutações detectadas** (58 JS/TS + 15 Go). Sem Git local inicializado no diretório.
- **Dívida e limites**: `pg_try_advisory_lock` e `LISTEN/NOTIFY` não possuem ACL por papel no PostgreSQL; catálogos de sistema (`pg_catalog`) continuam legíveis no mesmo banco; instalações anteriores ao PG 3 exigem migração/reinstalação de DDL (`CONTRACT_MISMATCH`/`NOT_INSTALLED`); não-dono chamando `grant`/`revoke` retorna `CONTRACT_MISMATCH` (`K2003`) em vez de `PERMISSION_DENIED`; ainda faltam política de retenção/expurgo de `events`, reconexão automática e evolução de contrato sem quebra no PostgreSQL.
- **Próxima ação sugerida**: evoluir contratos e retenção no PostgreSQL (adicionar campo compatível sem `CONTRACT_MISMATCH` e/ou política de retenção de histórico respeitando cursores ativos) ou levar os diagnósticos/contratos semânticos (`contracts.mjs`) para o fluxo PostgreSQL.

## MVP PG 4 — evolução compatível de contratos no PostgreSQL

Hipótese refutável. Um produtor pode evoluir aditivamente um tópico PostgreSQL já instalado (adicionando campos `NOT NULL` em `public."<table>"`) via `evolve(sourceV2)` sem apagar eventos antigos, sem alterar permissões/RLS nem interromper consumidores v1 já ativos. Consumidores v1 continuam lendo eventos antigos e novos recebendo apenas os campos que declararam; consumidores v2 exigem o novo campo após a evolução, recebem o payload completo em eventos v2 e falham fechado (`INVALID_PAYLOAD`) sem avançar o cursor se encontrarem um evento legado sem o campo novo. Tentativas de remover campo, mudar tipo, mudar `owner` ou mudar tabela são bloqueadas tanto na checagem offline (`checkEvolution`) quanto no banco (`BREAKING_CHANGE` / `K2005`). A checagem offline também detecta troca silenciosa de unidade (`UNIT_MISMATCH`) ou valor sintético (`EXAMPLE_MISMATCH`, ex.: centavos para reais) sem vazar valores de amostra no diagnóstico. A hipótese falha se um consumidor v1 receber campo não declarado, se um campo fora do contrato do produtor passar sem `INVALID_PAYLOAD`, se uma mudança incompatível for aceita no banco, ou se um consumidor v2 avançar sobre evento incompleto.

Responsáveis. Confiabilidade (subagente separado) escreve testes caixa-preta em `test/pg-evolution.test.mjs` e confirma falha antes da implementação. Coordenador implementa `evolution` em `pg-migration.mts`, `evolve`, `previewEvolve`, compatibilidade/projeção em `postgres.mts`, `checkEvolution`, demonstração real em `examples/pg-evolution-demo.mjs`, tipos, docs e mutações em `scripts/check.mjs`. Revisor independente audita diff, invariantes de compatibilidade/segurança SQL e regressões. Limites: não alterar motor SQLite ou broker Go, não sobrescrever `apply` com mudança silenciosa, preservar `test/pg-isolation.test.mjs`, sem credenciais no repositório, limpeza completa de banco e papéis temporários no host.

### Resultado MVP PG 4 · aprovado localmente e validado em PostgreSQL 18.6 real

- **Testes caixa-preta red-first**: 10/13 testes falharam com `ERR_ASSERTION` em `test/pg-evolution.test.mjs` antes da implementação (3 guardas legadas preservadas) e 13/13 passaram sem alteração após a implementação.
- **Revisão independente**: encontrou 2 bloqueadores (refresh de `producerFields` mascarando `PERMISSION_DENIED`/`SESSION_LOST`/`CONTRACT_MISMATCH` como `INVALID_PAYLOAD`, e `checkEvolution` ignorando troca de tabela física entre fontes `onInsert`) e 4 pontos importantes (validação rigorosa e falha fechada na omissão de `nextUnits`/`nextSample`, corrida entre `evolve()` e `INSERT`s em voo fechada com `LOCK TABLE ... IN SHARE MODE`, verificação completa da trigger em `target` após `K2005`, e 5 regressões + mutações extras). Todos corrigidos, cobertos em `test/pg-evolution-regressions.test.mjs`, validados no PostgreSQL 18.6 real e **reavaliados e aprovados** pelo revisor independente.
- **Validação em PostgreSQL 18.6 real (`npm run pg:evolve`)**: passou com `verified: true`, `cleaned: true` e `leakedEvoDbs: 0, leakedEvoRoles: 0`, provando com 4 papéis não-superuser isolados: bloqueio de consumidor v2 antes de `evolve`, bloqueio de remoção de campo / troca de `owner` / troca de tabela com `BREAKING_CHANGE` (`K2005`), `apply()` permanecendo estrito (`CONTRACT_MISMATCH`), `evolve()` idempotente preservando histórico/permissões/isolamento do produtor, **evolução ao vivo sem desconexão** de consumidor v1 (`zeroDowntimeV1Listener: true`) com projeção estrita `{id, paid}` em eventos v1 e v2, e falha fechada (`INVALID_PAYLOAD`) de consumidor v2 em evento legado v1 seguida de consumo completo dos eventos v2 após drenar o evento 1.
- **Verificação integrada (`node scripts/check.mjs`)**: TypeScript 5.9.2 OK, Lint OK, **121 testes Node** aprovados (50 de PostgreSQL), **38 testes/exemplos Go** + `go vet` aprovados e **89 mutações dirigidas detectadas** (74 JS/TS + 15 Go). Sem Git local inicializado no diretório.
- **Dívida e limites**: `evolve()` adquire lock `SHARE` na tabela de negócio durante a troca da trigger (permite `SELECT`, aguarda escritas em andamento e respeita `lock_timeout`); após `evolve(sourceV2)`, chamadas futuras a `grant`/`revoke` devem usar `sourceV2`; ainda faltam retenção/expurgo seguro de `events`, reconexão automática de listener e suporte a tipos além de `int2`/`int4`/`text`/`varchar`/`bool` e eventos de `UPDATE`/`DELETE`.
- **Próxima ação sugerida**: implementar retenção/expurgo seguro do histórico `events` no PostgreSQL (respeitando cursores ativos e detectando lacuna caso um consumidor atrase além da retenção) e/ou reconexão segura de listeners.

## MVP PG 5 — retenção e expurgo seguro do histórico no PostgreSQL

Hipótese refutável. O dono de um tópico PostgreSQL pode expurgar eventos antigos de `events` via `prune(source, options)` preservando um piso durável `head.floor` (`0 <= floor <= pos`). No modo seguro (padrão, `force: false`), `prune` remove apenas posições já confirmadas por todos os grupos em `progress` e por todos os grupos autorizados em `consumers` (tratando grupos autorizados sem linha em `progress` como posição `0`), sem apagar nada quando não houver consumidores ou respeitando `keep`/`before`. No modo forçado (`force: true`, exigindo `keep` ou `before` explícitos), `prune` remove eventos mesmo atrás de um consumidor lento e avança `head.floor` na mesma transação; ao consultar `retention(contract, group)`, o consumidor enxerga `expired > '0'`, e ao tentar `consume`/`listen`, falha fechado com `RETENTION_GAP` (`{ position, floor }`) sem avançar o cursor nem silenciar perda, inclusive quando `events` fica completamente vazia. A hipótese falha se o modo seguro apagar um evento pendente de qualquer grupo autorizado/ativo, se `force: true` aceitar execução sem limite explícito, ou se um consumidor atrasado ficar ocioso sem detectar `RETENTION_GAP`.

Responsáveis. Confiabilidade (subagente separado) escreve testes caixa-preta em `test/pg-retention.test.mjs` e confirma falha antes da implementação. Coordenador implementa `head.floor` e `pruneEvents` em `pg-migration.mts`, `previewPrune`, `prune`, `retention` e detecção atômica de `RETENTION_GAP` em `postgres.mts`, demonstração real em `examples/pg-retention-demo.mjs`, tipos, documentação e mutações em `scripts/check.mjs`. Revisor independente audita diff, ordem de locks/concorrência, segurança SQL e regressões. Limites: não alterar motor SQLite ou broker Go, preservar testes anteriores intactos, sem credenciais no repositório, limpeza completa de banco e papéis temporários no host.

### Resultado MVP PG 5 · aprovado localmente e validado em PostgreSQL 18.6 real

- **Testes caixa-preta red-first**: 10/10 testes falharam com `ERR_ASSERTION` em `test/pg-retention.test.mjs` antes da implementação e 10/10 passaram sem edição após a implementação.
- **Revisão independente**: encontrou 2 bloqueadores (mutação antiga em `scripts/check.mjs` ainda usando `rows.length`, e `parsePruneOptions` ignorando chaves desconhecidas/typos e lendo getters mutáveis duas vezes em operação destrutiva) e 3 pontos importantes (`ORDER BY e.pos` explícito na consulta externa de `k2:read`, documentação de `before` inclusivo / grupo novo após expurgo / lock `FOR UPDATE` em `head`, e 6 mutações adicionais), além de melhorias (`GET DIAGNOSTICS ROW_COUNT`, re-export de `PruneOptions` e despertar imediato de `listen` ocioso via `pg_notify` no teste real). Todos corrigidos, cobertos em `test/pg-retention-regressions.test.mjs` e **reavaliados e aprovados** pelo revisor independente.
- **Validação em PostgreSQL 18.6 real (`npm run pg:retention`)**: passou com `verified: true`, `cleaned: true`, `idleListenerWokenByForcePrune: true` e `leakedRetDbs: 0, leakedRetRoles: 0`, provando com 4 papéis não-superuser isolados: proteção quando não há consumidores, proteção de grupo autorizado em `consumers` sem linha em `progress`, expurgo seguro com `keep` e sem `keep` (idempotente), recusa de `prune` por consumidor, expurgo forçado (`force: true, keep: 0`) deixando `events` vazia com detecção imediata de `RETENTION_GAP` em `consume`/`listen` e `expired: '2'` em `retention()`, despertar imediato (`< 2s`) de `listen` ocioso via `pg_notify`, e continuidade normal do consumidor em dia.
- **Verificação integrada (`node scripts/check.mjs`)**: TypeScript 5.9.2 OK, Lint OK, **135 testes Node** aprovados (64 de PostgreSQL), **38 testes/exemplos Go** + `go vet` aprovados e **102 mutações dirigidas detectadas** (87 JS/TS + 15 Go). Sem Git local inicializado no diretório.
- **Dívida e limites**: `app.prune` mantém `FOR UPDATE` na linha única de `head` durante o `DELETE` (bloqueando commits de produtores enquanto executa; usar `before` para lotes menores em históricos grandes); não há agendamento automático de expurgo nem comando explícito de salto/reset de cursor após `RETENTION_GAP`; instalações anteriores ao PG 5 (sem `head.floor`) falham fechado até migração/reinstalação; reconexão automática de listener e suporte a `bigint`/`numeric` ou `UPDATE`/`DELETE` continuam fora do escopo.
- **Próxima ação sugerida**: implementar recuperação explícita de cursor após `RETENTION_GAP` (ex.: `resetToFloor` auditável para o dono) e/ou reconexão segura de listeners (com backoff e reaquisição de lock/LISTEN), ou expandir tipos/operações de captura (`bigint`/`numeric`, `UPDATE`/`DELETE`).

## MVP PG 6 — recuperação explícita e auditável de cursor após `RETENTION_GAP` (`resetToFloor`)

Hipótese refutável. O dono de um tópico PostgreSQL pode executar uma recuperação explícita e auditável de cursor via `resetToFloor(source, group)` (com prévia offline `previewResetToFloor(source, group)`). Quando `progress.pos < head.floor` (ou quando um grupo autorizado ainda não possui linha em `progress` e `head.floor > 0`), o comando avança o cursor do grupo exatamente para `head.floor` dentro de uma transação com locks apropriados (`meta IN SHARE MODE`, `pg_try_advisory_xact_lock` na mesma chave `[topic, group]` dos consumidores, `head FOR SHARE` e `progress ... FOR UPDATE`), grava um registro durável em `${schema}.resets` (`grp`, `from_pos`, `to_pos`, `skipped`, `reset_at`, `reset_by`, sem dados de payload) e retorna `{ group, fromPos, toPos, skipped, reset: true }`. Quando `pos >= head.floor` (ou sem linha em `progress` e `head.floor = 0`), a operação é idempotente: não retrocede o cursor, não cria linha fantasma nem grava salto falso em `resets`, retornando `{ group, fromPos, toPos, skipped: '0', reset: false }`. Após o reset, `retention(contract, group)` reporta `expired: '0'` e `consume`/`listen` retomam normalmente a partir de `floor + 1`. Antes do reset explícito, consumidores atrasados continuam falhando fechado com `RETENTION_GAP`. Papéis não-dono tentando chamar `resetToFloor` (e demais operações administrativas: `apply` em tópico existente, `grant`, `revoke`, `evolve`, `prune`) falham fechado com `PERMISSION_DENIED` (`42501`), sem alterar `progress` nem `resets`. A hipótese falha se houver salto automático silencioso, retrocesso de cursor, registro falso de auditoria, exposição de payload em `resets`, corrida com consumidor ativo ou `prune`, ou escalonamento de privilégio por não-dono.

Riscos principais. Concorrência com consumidor ativo no mesmo `(topic, group)` (mitigada por `pg_try_advisory_xact_lock` -> `K2006`/`GROUP_BUSY` e upsert monotônico `where progress.pos < excluded.pos`); corrida com `prune` concorrente (mitigada por `head FOR SHARE` bloqueando `FOR UPDATE` do expurgo); retrocesso de cursor ou auditoria falsa (mitigados por `check(to_pos>from_pos)`, `check(skipped=to_pos-from_pos)` e guarda `if current_pos >= current_floor`); exposição de dados sensíveis na trilha de auditoria (`resets` armazena apenas metadados de posição/grupo/autor/instante e permanece revogada de `PUBLIC` e sem `GRANT` para consumidores); instalações pré-PG 6 (sem `resets`) falhando fechado com `K2003` (`CONTRACT_MISMATCH`).

Aceite. Testes caixa-preta red-first em `test/pg-reset.test.mjs` cobrindo grupo atrasado, grupo autorizado sem linha em `progress`, idempotência (`pos === floor`, `pos > floor`, sem linha com `floor = 0`), concorrência/advisory lock (`GROUP_BUSY`), recusa por não-dono (`PERMISSION_DENIED`), integridade do DDL de `resets` e separação `42501`, mapeamento completo de erros e retomada após reset em `floor + 1`. Revisão independente aprovada, `node scripts/check.mjs` e testes Go verdes com novas mutações dirigidas em `scripts/check.mjs`. Demonstração real `examples/pg-reset-demo.mjs` (`npm run pg:reset`) pronta e validada se PostgreSQL local estiver acessível com variáveis de ambiente.

Responsáveis. Confiabilidade (subagente separado) em `test/pg-reset.test.mjs` (red-first, sem editar produção). Implementador (subagente separado) em `pg-migration.mts`, `postgres.mts`, `pg-types.mts`, `examples/pg-reset-demo.mjs` e `package.json` (sem editar `test/`). Revisor independente (subagente separado) em inspeção de diff, invariantes e aprovação. Coordenador em `PLANO.md`, `README.md`, `docs/postgres.md`, `docs/equipes.md`, `scripts/check.mjs`, integração, verificação completa, PR e CI.

Limites. Não alterar o motor SQLite (`engine.mjs`, `journal.mjs`, `sdk.mts`) nem o broker Go (`broker/`). Preservar todos os testes existentes intactos. Não criar expurgo ou reset automático em segundo plano. Não gravar credenciais no repositório. Limpar todos os bancos e papéis temporários nos demos reais de PostgreSQL.

### Resultado MVP PG 6 · aprovado localmente (CI remota executa `-race`)

- **Testes caixa-preta red-first (`test/pg-reset.test.mjs`)**: 11/11 testes falharam antes da implementação (`ERR_ASSERTION` / funções ausentes) e 11/11 passaram sem edição do implementador (o próprio agente de confiabilidade ajustou apenas o alias `done` -> `reset_done` no mock `ResetSession` para alinhar ao contrato `as reset_done` de `k2:reset_result`).
- **Revisão independente (`Independent Reviewer`)**: **aprovada** com **0 bloqueadores**, 4 pontos importantes e 5 melhorias. Todos os pontos importantes foram tratados: espera determinística por advisory lock em `examples/pg-reset-demo.mjs` via `pg_backend_pid()` e `pg_locks` (`objsubid = 1`, mais testes de não-dono para `apply`/`evolve`), regressões em `test/pg-reset-regressions.test.mjs` (`CLIENT_BUSY`, `INVALID_POSITION`/resultado vazio, `42P01 -> NOT_INSTALLED`, não-vazamento em `RESET_UNKNOWN`, `SESSION_LOST` sem `BEGIN`, `attnotnull` em `resetsColumnsCheck` e seed `0` em `hashtextextended`), documentação explícita do risco de grupo não registrado/typo reter `prune` seguro, e integração/mutações dirigidas em `scripts/check.mjs`.
- **Verificação integrada (`node scripts/check.mjs` + `go test -count=1 ./broker/...`)**: TypeScript 5.9.2 OK, Lint OK (incluindo `examples/pg-reset-demo.mjs`), **150/150 testes Node** aprovados (**79 de PostgreSQL**), **38 testes/exemplos Go** + `go vet` aprovados e **120 mutações dirigidas detectadas** (**105 JS/TS + 15 Go**, incluindo 18 novas para PG 6; a mutação equivalente `omitir groupName em previewResetToFloor` foi substituída por `omitir invalidação de sessão em falha de ROLLBACK do reset`, e a mutação `aceitar colunas anuláveis em resetsColumnsCheck` flagrou uma lacuna real coberta pela regressão).
- **Limitações ambientais locais**: `npm run pg:reset` (PostgreSQL real) não foi executado neste runner por ausência de `PGHOST`/`PGUSER`/`PGDATABASE` no ambiente; `go test -race` exige `gcc`/cgo ausente localmente e é validado no job Linux da CI (`.github/workflows/check.yml`).
- **Dívida e limites**: instalações pré-PG 6 (sem a tabela `resets`) falham fechado com `CONTRACT_MISMATCH` (`K2003`) nas operações administrativas após a checagem de dono (`PERMISSION_DENIED` / `42501`); chamar `resetToFloor` em grupo não registrado ou com erro de digitação quando `head.floor > 0` cria linha em `progress` e retém o `prune` seguro nesse piso; `resetsColumnsCheck` ainda não valida a coluna `id` nem as `check` constraints; reconexão automática de listener e tipos adicionais/`UPDATE`/`DELETE` permanecem fora do escopo.
- **Próxima ação sugerida**: executar `npm run pg:reset` em host com PostgreSQL real configurado, decidir se `resetToFloor` deve exigir existência prévia em `consumers` (ou aceitar modo explícito para grupo revogado), e avançar para reconexão segura de listeners (com backoff e reaquisição de lock/`LISTEN`) ou novos tipos/operações de captura.
