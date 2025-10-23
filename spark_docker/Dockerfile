FROM apache/spark:3.5.5

USER root
RUN apt-get update && \
    apt-get install -y openssh-server vim curl wget && \
    mkdir /var/run/sshd && \
    echo 'root:root' | chpasswd && \
    echo "PermitRootLogin yes" >> /etc/ssh/sshd_config && \
    echo "PasswordAuthentication yes" >> /etc/ssh/sshd_config

# Diretório de JARs
RUN mkdir -p /opt/spark/jars
WORKDIR /opt/spark/jars

# === Instalar Hadoop 3.3.6 + dependências AWS e Iceberg ===
RUN wget https://repo1.maven.org/maven2/org/apache/hadoop/hadoop-common/3.3.6/hadoop-common-3.3.6.jar && \
    wget https://repo1.maven.org/maven2/org/apache/hadoop/hadoop-hdfs/3.3.6/hadoop-hdfs-3.3.6.jar && \
    wget https://repo1.maven.org/maven2/org/apache/hadoop/hadoop-aws/3.3.6/hadoop-aws-3.3.6.jar && \
    wget https://repo1.maven.org/maven2/com/amazon/aws/aws-java-sdk-bundle/1.12.262/aws-java-sdk-bundle-1.12.262.jar && \
    wget https://repo1.maven.org/maven2/org/apache/iceberg/iceberg-spark-runtime-3.5_2.12/1.5.2/iceberg-spark-runtime-3.5_2.12-1.5.2.jar

# Variáveis do Spark
ENV SPARK_HOME=/opt/spark
ENV PATH=$SPARK_HOME/bin:$PATH

# Expor portas
EXPOSE 22 7077 8080

# Rodar SSH
CMD ["/usr/sbin/sshd", "-D"]
