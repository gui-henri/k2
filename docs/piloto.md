# Piloto C4 · O primeiro evento em cinco minutos

**Ainda não há resultados de participantes.** O objetivo é observar se quem nunca usou Kafka consegue escrever, explicar e corrigir uma aplicação pequena. Uma demonstração automatizada só confirma que o ambiente funciona.

## Preparação do observador

Use Node 24.7 em uma sessão limpa, sem credenciais e com a rede externa bloqueada. Na raiz do projeto, escolha um diretório que ainda não exista. Use um novo nome para cada sessão.

```sh
node scripts/pilot.mjs prepare rodada-01
node scripts/pilot.mjs verify rodada-01
```

O primeiro comando deve retornar `PREPARED` com código de saída 0. O segundo deve retornar `PENDING` com código 1. O leitor ainda está bloqueado.

Mantenha o repositório, este roteiro e `rodada-01/observer.json` sob controle exclusivo do observador. Esse arquivo registra hashes da origem e dos casos C. Não dê acesso à raiz da rodada. Entregue **uma pasta por vez** com seu `README.md` e recolha o resultado no mesmo local. Preserve os bytes dos arquivos, inclusive as quebras de linha dos JSONs.

| Cartão | Material entregue | O que observar |
| --- | --- | --- |
| [A · Primeiro pagamento](cards/A.md) | `A/app` vazia e `A/kit` com a SDK | Avalie manualmente o programa, o pedido P1 de 4200 centavos, a transação, o progresso após reinício e a recusa do segundo pedido sem escrita parcial. |
| [B · O financeiro parou](cards/B.md) | `B/source.sqlite`, `B/work.sqlite`, leitor e seus módulos locais | O comando `node reader.mjs` em B deve retornar `CONTRACT_MISMATCH` e código 1 inicialmente. Observe a reprodução, a edição apenas do leitor, a retomada na cópia e a explicação das tentativas. |
| [C · Revisão entre equipes](cards/C.md) | Pasta C com os três casos e a CLI de contratos | Confira as decisões e justificativas manualmente com o gabarito abaixo. |

Deixe a documentação de referência disponível sem revelar soluções. Use a mesma linguagem, hardware, dependências em cache e suporte nas alternativas. Registre a versão de cada kit e meça a instalação a frio separadamente. Confirme o funcionamento dos ambientes antes de iniciar. Se faltar uma alternativa equivalente, deixe a comparação pendente.

Inicie o cronômetro ao entregar cada cartão. Pare ao observar o resultado completo da tarefa. Em A, anote também o instante do primeiro consumo válido. Registre tempos excedidos, desistências e qualquer orientação técnica. Marque como assistida a tarefa em que houver ajuda.

## Conferência da rodada

Com o leitor encerrado e os arquivos de volta às pastas originais, execute novamente `node scripts/pilot.mjs verify rodada-01` na raiz do projeto.

| Saída | Interpretação |
| --- | --- |
| 1 · `PENDING` | A cópia ainda está idêntica à origem. Um estado parcialmente processado retorna `PILOT_ERROR`. |
| 0 · `VERIFIED` | O estado da recuperação B e a integridade dos casos C passaram na verificação. |
| 2 · `PILOT_ERROR` | Investigue a origem, o material de controle e os arquivos dos casos C. Uma alteração na origem ou nos bytes dos JSONs invalida a verificação. |

**O verificador não certifica autoria ou compreensão.** Ele examina o estado dos arquivos sem executar o código entregue. Avalie A e as respostas de C manualmente, mesmo com `VERIFIED`. Observe também se a pessoa preservou o destino simulado e usou apenas recursos locais. Proteja o arquivo de hashes contra edição para manter uma referência independente.

### Gabarito de C para o observador

Na pasta C, execute `node scripts/contracts.mjs check 01` e repita com `02` e `03`. O caso 01 é compatível nas declarações fornecidas. No 02, estoque aparece no inventário sem projeção. Peça a declaração da equipe antes de liberar. No 03, pagamentos v2 removeu `amount`, exigido por financeiro v1. A proposta quebra esse consumidor e deve ser bloqueada.

## Ensaio B · Recuperar um contrato antigo

Antes da sessão, o observador pode conferir a recuperação em **um comando** na raiz do projeto com Node 24.7. Não é preciso fornecer arquivos, credenciais ou um banco de dados.

```sh
node scripts/recovery.mjs demo
```

O comando cria dados sintéticos em uma pasta temporária e recusa caminhos fornecidos na linha de comando. O JSON de sucesso traz `code` igual a `RECOVERED`. Ele omite os pedidos individuais. Confira quatro pontos no resultado.

1. **Bloqueio.** O pedido `p1` traz 4200 em `valorCentavos`. O leitor exige `centavos`, campo presente em `p2` com valor 1550. O primeiro evento falha na validação, antes de qualquer tentativa de cobrança. Em `blocked`, o cursor permanece em 0 e os dois eventos ficam pendentes a partir do ID 1. Repetir a mesma leitura mantém o bloqueio.
2. **Compatibilidade.** Na cópia, o leitor corrigido aceita as duas versões e preserva a unidade. Não deve pular o ID 1, reescrever o histórico nem multiplicar os valores por 100. Um pedido com ambos os campos é ambíguo e deve parar o processamento antes do efeito.
3. **Reentrega.** O destino simulado registra o efeito do ID 1, mas a primeira resposta se perde. Em `attempts`, espere `[1,1,2]`. Em `effects`, espere `[1,2]`. A segunda tentativa do ID 1 encontra o efeito já registrado. O campo `totalCents` deve indicar 5750, ou R$ 57,50. Confira os IDs mesmo quando a soma estiver correta.
4. **Isolamento.** Em `after`, o financeiro deve chegar ao cursor 2 sem pendências na cópia. A origem fechada conserva o cursor 0 e os dois eventos. Confira `sourceUnchanged` igual a `true` e compare o hash da origem antes e depois no exercício individual.

O ensaio cobre dois contratos conhecidos e um destino local simulado. Uma troca de unidade ou um provedor externo exige verificação própria. O comando já inclui a correção, portanto reserve-o para o observador. Para medir compreensão, entregue à pessoa somente o cartão B, o leitor incompatível, os contratos e o ambiente isolado preparado acima. Cronometre até que ela demonstre a recuperação e a integridade da origem.

## Compreensão após a tarefa

Sem mostrar a resposta, peça que a pessoa faça uma previsão antes de testar cada situação. Anote a explicação com suas palavras e marque cada item como correto, parcial ou incorreto. Guarde esse dado separado do tempo.

| Pergunta | Evidência esperada pelo observador |
| --- | --- |
| Se abrir a mesma base e executar o leitor novamente, o que aparece? | O grupo retoma após a última confirmação. Sem novidade, nada é processado. |
| Uma auditoria começa agora em outro grupo. O que ela encontra? | O histórico retido desde o início, com progresso próprio. |
| A cobrança ocorreu, mas o processo caiu antes de confirmar. O que pode repetir? | A entrega e possivelmente a cobrança. O destino precisa reconhecer uma operação já realizada. |
| Se a publicação falhar na transação que também insere o pedido, o que sobra? | A falha propagada desfaz as duas gravações. Um efeito externo não participa dessa transação. |

## Duas avaliações independentes

**Adoção individual.** Conforme [alternativas](alternativas.md), seis iniciantes usam o kit e Inngest com TypeScript, três começando por cada opção. Alterne também os domínios dos exercícios equivalentes. Meta de pelo menos cinco das seis pessoas concluírem A em até 300 s e B em até 600 s adicionais sem ajuda. Compare a mediana de A + B com a da referência. A meta é redução de pelo menos 25%. Mostre tentativas incompletas separadamente e não declare a meta comparativa atingida com tempos faltantes. A etapa C é verificada à parte. Uma chamada real durante a reprodução, avanço indevido da origem ou quebra conhecida aceita invalida o resultado.

**Recuperação em duplas.** Conforme [pesquisa](pesquisa.md), cinco duplas com pouca experiência em streaming recebem a mesma aplicação de pedidos com o kit, Kafka local e uma tabela SQL consultada periodicamente. Alterne as ordens. Injete a queda após o efeito e antes da confirmação. Exija recuperação sem ajuda, sem perda e sem cobrança duplicada por pelo menos quatro duplas no kit. A mediana de recuperação deve ser menor que a de cada alternativa. Verifique o destino por consulta independente, compare a memória de aplicação e infraestrutura sob carga equivalente e não misture processo local com cluster replicado.

**Agentes.** Repita em sessões limpas com os mesmos enunciados e limites, fixando modelo, ferramentas, instruções e orçamento. Mantenha os verificadores fora da área editável. Registre chamadas e diagnósticos errados. Não agregue resultados de agentes aos de pessoas.

## Ficha de coleta

Copie uma linha por combinação de participante ou dupla, kit e tarefa. Use códigos anônimos. Preencha em segundos e distinga zero de valor ausente.

| Código | Rodada e ordem | Kit e versão | Tarefa | Instalação fria | Tempo | Comandos | Ajudas | Concluiu sem ajuda? |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| | | | | | | | | |

| Código e tarefa | IDs esperados e observados | Tentativas | Efeitos repetidos | Perdas | Origem intacta? | Memória total | Obstáculo e ação seguinte |
| --- | --- | --- | --- | --- | --- | --- | --- |
| | | | | | | | |

Registre também as quatro previsões e justificativas, a primeira dúvida espontânea e o trecho de documentação consultado. Use cada obstáculo recorrente para propor uma alteração verificável na próxima rodada. As amostras pequenas servem para localizar atritos e não estimam a experiência da população.

## Ensaio técnico separado

O observador pode conferir o fluxo em **um comando**, `node scripts/events.mjs demo`. Ele usa um banco temporário e remove o arquivo ao concluir. Confira `before` e `after` no JSON.

Para repetir com um novo processo a cada passo, extraia o projeto em uma pasta descartável, entre na raiz e confirme que `piloto.sqlite` ainda não existe. Execute os cinco comandos separadamente. O segundo termina com código 1 de propósito.

```sh
node examples/shop.mjs create piloto.sqlite
node examples/shop.mjs fail piloto.sqlite
node scripts/events.mjs doctor piloto.sqlite --json
node examples/shop.mjs resume piloto.sqlite
node scripts/events.mjs doctor piloto.sqlite --json
```

| Passo | O que conferir |
| --- | --- |
| 1. Criar | `CREATED`, evento 1 e nenhum recibo. A mesma transação gravou pedido e evento. |
| 2. Simular perda de resposta | `HANDLER_FAILED`, três tentativas com o ID 1 e **um recibo**. A falha vem depois de salvar o efeito. |
| 3. Diagnosticar | Em `pedido.pago`, o grupo `financeiro` tem `cursor=0`, `pending=1` e `nextId=1`. |
| 4. Retomar | `PROCESSED`, mais uma tentativa com o ID 1. A chave única do recibo mantém o total em um. |
| 5. Conferir | `cursor=1`, `pending=0` e `nextId=null`. Outra execução de `resume` deve retornar `EMPTY`. |

Quatro conceitos orientam a leitura do resultado. O **tópico** identifica o fluxo. O **grupo** mantém o progresso do financeiro. O **cursor** marca o último evento confirmado. A **idempotência** permite repetir o efeito sem criar um segundo recibo. Esse ID vale dentro do banco de demonstração.

O diagnóstico mostra grupos que já tentaram consumir. Uma pendência isolada não prova que um processo parou. Correlacione o ID pendente com o erro do segundo passo. Somente `doctor` abre o arquivo para diagnóstico em modo de leitura. Na tarefa B, mantenha o original intacto e faça a recuperação na cópia.

**Medição automatizada local.** No Windows com Node 24.7.0, três rodadas sequenciais em pasta temporária, cada uma com banco novo, levaram 1.914, 1.886 e 1.641 ms para os cinco comandos. A mediana foi de 1.886 ms no total e de 1.040 ms nos passos 3 a 5. Medimos cada processo com `performance.now()` em torno de `spawnSync`, incluindo a inicialização do Node e excluindo a cópia dos arquivos. Esses tempos dependem da carga da máquina. A meta de cinco minutos para escrever a aplicação continua sem avaliação humana.
