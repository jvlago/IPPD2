cat << 'EOF' > README.md
# Análise Distribuída de Logs de Acesso — Hadoop MapReduce e Apache Spark

Implementação distribuída das consultas analíticas (Q1 a Q5) sobre logs de acesso utilizando **Apache Hadoop MapReduce** (Java) e **Apache Spark** (PySpark), desenvolvida para a disciplina de Introdução ao Processamento Paralelo e Distribuído (IPPD).

> **Observação:** No Hadoop MapReduce foram implementadas as consultas **Q1 a Q4** (sendo a Q5 opcional no escopo do trabalho). No Apache Spark foram implementadas todas as consultas (**Q1 a Q5**).

---

## 1. Estrutura do Repositório

* `hadoop/` — Código-fonte Java das consultas MapReduce (Q1–Q4)
* `spark/` — Scripts PySpark das consultas (Q1–Q5)
* `scripts/01_gerar_e_enviar_hdfs.sh` — Geração das bases sintéticas e upload para o HDFS
* `scripts/02_compilar_hadoop.sh` — Compilação das classes Java e geração do JAR
* `scripts/03_validar_exemplo.sh` — Execução e validação contra `resultados_esperados.txt`
* `scripts/04_experimentos_q2.sh` — Bateria de experimentos de desempenho (Q2)
* `scripts/05_empacotar_entrega.sh` — Empacotamento final dos arquivos para entrega
* `logs_exemplo.csv` — Base de exemplo para validação funcional
* `resultados_esperados.txt` — Gabarito oficial das consultas sobre `logs_exemplo.csv`

---

## 2. Preparação do Ambiente (Cluster Xivoco)

1. Inicie a alocação do cluster **Xivoco** configurado com **4 nós** e inicialize os serviços do HDFS e YARN:

    ./iniciar-cluster.sh

2. *(Opcional)* Verifique se os daemons, DataNodes e NodeManagers estão ativos:

    jps
    hdfs dfsadmin -report
    yarn node -list

3. Acesse o diretório do projeto e conceda permissão de execução aos scripts de automação:

    cd ~/IPPD2
    chmod +x scripts/*.sh

4. Crie o diretório de entrada no HDFS e envie o arquivo de exemplo:

    hdfs dfs -mkdir -p /dados/logs
    hdfs dfs -put -f logs_exemplo.csv /dados/logs/

---

## 3. Compilação (Hadoop MapReduce)

Para compilar as classes Java do MapReduce e empacotar o arquivo `.jar` utilizado pelo Hadoop:

    bash scripts/02_compilar_hadoop.sh

*(Os scripts em PySpark não exigem etapa prévia de compilação.)*

---

## 4. Execução e Validação (Base de Exemplo)

O script abaixo executa as consultas no **Hadoop MapReduce (Q1–Q4)** e no **Apache Spark (Q1–Q5)** sobre `/dados/logs/logs_exemplo.csv`, recupera as saídas geradas no HDFS e compara os resultados obtidos com `resultados_esperados.txt`:

    bash scripts/03_validar_exemplo.sh

### Inspeção Manual das Saídas no HDFS *(Opcional)*

Caso deseje consultar os diretórios ou arquivos de saída diretamente no HDFS após a validação:

    # Listar diretórios de saída gerados
    hdfs dfs -ls /dados/saida_validacao

    # Visualizar saída da Q2 no Hadoop MapReduce
    hdfs dfs -cat /dados/saida_validacao/hadoop/Q2/part-r-*

    # Visualizar saída da Q2 no Apache Spark
    hdfs dfs -cat /dados/saida_validacao/spark/Q2/part-*

---

## 5. Execução dos Experimentos de Desempenho

1. **Gerar as bases experimentais e enviá-las ao HDFS:**

    bash scripts/01_gerar_e_enviar_hdfs.sh

   *(Opcional)* Conferir os tamanhos dos arquivos carregados:

    hdfs dfs -ls -h /dados/logs

2. **Executar os experimentos comparativos de desempenho (Consulta Q2):**

    bash scripts/04_experimentos_q2.sh

---

## 6. Empacotamento da Entrega *(Opcional)*

Para reunir os códigos-fonte, scripts e resultados em um único arquivo compactado:

    bash scripts/05_empacotar_entrega.sh
EOF