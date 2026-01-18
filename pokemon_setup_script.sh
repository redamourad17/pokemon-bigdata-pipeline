wget https://downloads.apache.org/hadoop/common/hadoop-3.3.6/hadoop-3.3.6.tar.gz
tar -xvzf hadoop-3.3.6.tar.gz
sudo mv hadoop-3.3.6 /usr/local/hadoop
ssh master
sudo nano $HADOOP_HOME/etc/hadoop/[core-site.xml]
sudo nano $HADOOP_HOME/etc/hadoop/[hdfs-site.xml]
sudo nano $HADOOP_HOME/etc/hadoop/[mapred-site.xml]
sudo nano $HADOOP_HOME/etc/hadoop/[yarn-site.xml]
$HADOOP_HOME/etc/hadoop/workers
$HADOOP_HOME/etc/hadoop/worker1
ssh worker1
ssh master
scp -r $HADOOP_HOME/etc/hadoop worker[N]:/usr/local/hadoop/etc/
scp -r $HADOOP_HOME/etc/hadoop worker1:/usr/local/hadoop/etc/
hdfs namenode -format
start-dfs.sh
start-yarn.sh
ssh worker1
scp -r $HADOOP_HOME/etc/hadoop worker1:/usr/local/hadoop/etc/
hdfs namenode -format
start-dfs.sh
start-yarn.sh
sudo nano $HADOOP_HOME/etc/hadoop/hadoop-env.sh
ssh worker1
sudo nano $HADOOP_HOME/etc/hadoop/hadoop-env.sh
ssh worker1
ssh-keygen -t rsa -P ""
ssh-copy-id master
ssh worker1
sudo nano $HADOOP_HOME/etc/hadoop/workers
ssh-keygen -t rsa -P ""
ssh-copy-id worker1
ssh worker1
ssh-keygen -t rsa -P ""
ssh-copy-id worker1
ssh worker1
$HADOOP_HOME/etc/hadoop/workers
$HADOOP_HOME/etc/hadoop/worker1
ssh worker1
hdfs namenode -format
start-dfs.sh
start-yarn.sh
ssh worker1
ssh worker1
sudo bash master_install_spark_jupyter.sh
sudo bash C:\Users\redam\Downloads\Spark_config (1)\master_install_spark_jupyter.sh
sudo bash C:\Users\redam\OneDrive\Desktop\Spark_config\master_install_spark_jupyter.sh
cd C:\Users\redam\OneDrive\Desktop\Spark_config
chmod 700 ~/.ssh
chmod 600 ~/.ssh/authorized_keys
chown -R master:master ~/.ssh
chown -R master ~/.ssh
ssh-keygen -t rsa -b 4096 -C master
start-dfs.sh
start-yarn.sh
ssh-copy-id worker1
sudo bash master_install_spark_jupyter.sh
sudo nano master_install_spark_jupyter.sh
cd $HADOOP_HOME
sbin/stop-yarn.sh
start-yarn.sh
ssh worker1
ssh-keygen -t rsa -b 4096 -C
ssh-keygen -t rsa -b 4096 -C "master"
ls -l ~/.ssh/id_rsa.pub
ssh-copy-id master
ssh-copy-id worker1
ssh worker1
hdfs namenode -format
start -dfs.sh
start-dfs.sh
start-yarn.sh
sudo bash master_install_spark_jupyter.sh
ls ~/.ssh/id_rsa.pub
ssh-copy-id user@master_ip
ssh-copy-id user@masternode_ip
ssh-copy-id user@master
ssh-copy-id master
ssh worker1
scp C:\Users\redam\OneDrive\Desktop\Spark_config\master_install_spark_jupyter.sh master
scp C:\Users\redam\OneDrive\Desktop\Spark_config\master_install_spark_jupyter.sh master@10.0.0.99/home/masterexit
ssh worker1
ssh worker1
ssh-keygen -t rsa
ssh-copy-id worker
ssh adm-esilv-mcscin5a1825-0092.westeurope.cloudapp.azure.com
ssh adm-mcsc@esilv-mcscin5a1825-0092.westeurope.cloudapp.azure.com
ssh-copy-id worker1
ssh worker1
sudo wget https://downloads.apache.org/hadoop/common/hadoop-3.3.6/hadoop-3.3.6.tar.gz
sudo tar -xzf hadoop-3.3.6.tar.gz
sudo mv hadoop-3.3.6 hadoop
sudo chown -R $USER:$USER hadoop
ssh worker1
ssh worker1
ls /opt/hadoop/etc/hadoop/
nano /opt/hadoop/etc/hadoop/core-site.xml
spark-shell --master spark://master:7077
echo $SPARK_HOME
which spark-shell
cd /usr/local/spark/conf
cp spark-env.sh.template spark-env.sh
nano spark-env.sh
ssh worker1
nano /opt/hadoop/etc/hadoop/hdfs-site.xml
ssh worker1
sudo mkdir -p /var/hadoop/dfs/namenode
sudo mkdir -p /var/hadoop/dfs/datanode
sudo chown -R $USER:$USER /var/hadoop/dfs/
ssh worker1
echo $HADOOP_HOME
ls /usr/local/hadoop
export HADOOP_HOME=/usr/local/hadoop
ssh worker1
hdfs namenode -format
start-dfs.sh
sudo apt install openssh-server -y
sudo systemctl enable ssh
sudo systemctl start ssh
sudo systemctl status ssh
ssh worker1
ssh-keygen -t rsa -b 4096
cat ~/.ssh/id_rsa.pub >> ~/.ssh/authorized_keys
chmod 700 ~/.ssh
chmod 600 ~/.ssh/authorized_keys
ssh localhost
ssh worker1
ssh-copy-id worker1
rm -rf ~/.ssh
ssh-keygen -t rsa -b 4096
ls ~/.ssh
cat ~/.ssh/id_rsa.pub >> ~/.ssh/authorized_keys
chmod 700 ~/.ssh
chmod 600 ~/.ssh/authorized_keys
ssh localhost
ssh master
rm -rf ~/.ssh
ssh master
ls -l ~/.ssh
ssh-keygen -t rsa -b 4096
ls -l ~/.ssh
cat ~/.ssh/id_rsa.pub >> ~/.ssh/authorized_keys
chmod 700 ~/.ssh
chmod 600 ~/.ssh/authorized_keys
ssh localhost
ssh master
ssh worker1
ssh-copy-id worker1
ssh worker1
ssh worker1
ssh localhost
ssh master
ssh worker1
start-dfs.sh
echo $HADOOP_HOME
which start-dfs.sh
ls $HADOOP_HOME
cd $HADOOP_HOME/logs
tail -n 50 hadoop-*-namenode-*.log
tail -n 50 hadoop-*-datanode-*.log
echo $HADOOP_HOME
ls /usr/local/hadoop
nano /usr/local/hadoop/etc/hadoop/core-site.xml
ssh worker1
hdfs getconf -confKey fs.defaultFS
nano /usr/local/hadoop/etc/hadoop/hadoop-env.sh
stop-dfs.sh
start-dfs.sh
ssh worker1
hdfs dfs -ls /
hdfs dfs -mkdir /test
hdfs dfs -ls /
sudo wget https://downloads.apache.org/spark/spark-3.5.1/spark-3.5.1-bin-hadoop3.tgz
sudo wget https://archive.apache.org/dist/spark/spark-3.5.1/spark-3.5.1-bin-hadoop3.tgz
sudo tar -xzf spark-3.5.1-bin-hadoop3.tgz
sudo mv spark-3.5.1-bin-hadoop3 spark
sudo chown -R $USER:$USER /usr/local/spark
ssh worker1
scp /usr/local/spark/conf/spark-env.sh worker:/usr/local/spark/conf/
scp /usr/local/spark/conf/spark-env.sh worker1:/usr/local/spark/conf/
ssh worker1
sudo wget https://archive.apache.org/dist/kafka/3.7.0/kafka_2.13-3.7.0.tgz
sudo mv kafka_2.13-3.7.0 kafka
sudo tar -xzf kafka_2.13-3.7.0.tgz
sudo mv kafka_2.13-3.7.0 kafka
sudo chown -R $USER:$USER /usr/local/kafka
ls /usr/local/kafka
mkdir -p /usr/local/kafka/data
nano /usr/local/kafka/config/kraft/server.properties
cd /usr/local/kafka
KAFKA_CLUSTER_ID=$(bin/kafka-storage.sh random-uuid)
bin/kafka-storage.sh format -t $KAFKA_CLUSTER_ID -c config/kraft/server.properties
cd /usr/local/kafka
bin/kafka-server-start.sh -daemon config/kraft/server.properties
bin/kafka-topics.sh --list --bootstrap-server master:9092
cd /usr/local/kafka
bin/kafka-topics.sh   --create   --bootstrap-server master:9092   --replication-factor 1   --partitions 3   --topic pokemon_demo
bin/kafka-topics.sh --describe --bootstrap-server master:9092 --topic pokemon_demo
bin/kafka-console-producer.sh --broker-list master:9092 --topic pokemon_demo
bin/kafka-console-consumer.sh   --bootstrap-server master:9092   --topic pokemon_demo   --from-beginning
sudo apt install postgresql postgresql-contrib -y
sudo systemctl status postgresql
sudo systemctl status postgresql@14-main
sudo -u postgres psql
sudo -u postgres psql -c "SELECT version();"
sudo apt install timescaledb-2-postgresql-16 -y
wget -qO- https://packagecloud.io/timescale/timescaledb/gpgkey | sudo tee /etc/apt/trusted.gpg.d/timescale.asc > /dev/null
echo "deb https://packagecloud.io/timescale/timescaledb/ubuntu/ $(lsb_release -cs) main" | sudo tee /etc/apt/sources.list.d/timescaledb.list
apt search timescaledb | grep postgresql-16
sudo apt install timescaledb-2-postgresql-16 -y
sudo timescaledb-tune
sudo systemctl restart postgresql
sudo -u postgres psql
wget -q -O - https://packages.grafana.com/gpg.key | sudo apt-key add -
echo "deb https://packages.grafana.com/oss/deb stable main" | sudo tee /etc/apt/sources.list.d/grafana.list
sudo apt install -y grafana
sudo systemctl enable grafana-server
sudo systemctl start grafana-server
sudo systemctl status grafana-server
ssh -L 3000:localhost:3000 adm-mcsc@esilv-mcscin5a1825-0093.westeurope.cloudapp.azure.com
ssh -L 3000:localhost:3000 adm-mcsc@10.0.0.99
sudo systemctl status grafana-server
hdfs dfs -mkdir -p /demo/kafka_to_hdfs
hdfs dfs -mkdir -p /demo/checkpoints/kafka_to_hdfs
nano ~/stream_kafka_demo_to_hdfs.py
spark-submit   --master spark://master:7077   --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1   ~/stream_kafka_demo_to_hdfs.py
cd /usr/local/kafka
bin/kafka-console-producer.sh --broker-list master:9092 --topic pokemon_demo
hdfs dfs -ls /demo/kafka_to_hdfs
hdfs dfs -cat /demo/kafka_to_hdfs/part-* | head
bin/kafka-console-producer.sh --broker-list master:9092 --topic pokemon_demo
spark-submit   --master spark://master:7077   --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1   ~/stream_kafka_demo_to_hdfs.py
hdfs dfs -ls /demo/kafka_to_hdfs
