#!/usr/bin/env bash
# Запускати з папки lab8, коли контейнери Hadoop уже працюють
set -e
JAR=lab8-1.0-jar-with-dependencies.jar

mvn -q clean compile assembly:single
docker cp target/$JAR namenode:/tmp/
docker cp data/numbers.txt namenode:/tmp/
docker cp data/points.txt namenode:/tmp/

docker exec namenode bash -c "
set -e
export HADOOP_CLIENT_OPTS=-Dfile.encoding=UTF-8
hdfs dfsadmin -safemode wait
hdfs dfs -rm -r -f /user/root/lab8
hdfs dfs -mkdir -p /user/root/lab8/input
hdfs dfs -put /tmp/numbers.txt /tmp/points.txt /user/root/lab8/input/

echo '########## 1. Приклад: числа більше / не більше 60 ##########'
hadoop jar /tmp/$JAR com.example.App /user/root/lab8/input/numbers.txt /user/root/lab8/count
hdfs dfs -cat /user/root/lab8/count/part-r-00000

echo '########## 2. K-means, k=3 ##########'
hadoop jar /tmp/$JAR com.example.KMeans /user/root/lab8/input/points.txt /user/root/lab8/kmeans 3 20
echo '--- номер кластера та точка ---'
hdfs dfs -cat /user/root/lab8/kmeans/clusters/part-r-00000
"
