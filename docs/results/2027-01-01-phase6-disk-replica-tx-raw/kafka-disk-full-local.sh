# r2.sh <id> <guard 0|1> <rounds>: 조용한 재현. 디스크를 30초 채운 뒤 토픽이 남아 있는지 본다
set -u; I=$1; G=$2; N=$3; D=/tmp/kd$I; C=kt$I
sudo docker rm -f $C >/dev/null 2>&1; sudo umount $D 2>/dev/null; mkdir -p $D; truncate -s 600M /tmp/k$I.img; mkfs.ext4 -q -F -m 0 /tmp/k$I.img; sudo mount -o loop /tmp/k$I.img $D; sudo chown 1000:1000 $D
GUARD='while [ "$(df -Pm /data | tail -1 | tr -s " " | cut -d" " -f4)" -lt 100 ]; do echo "guard: low disk"; sleep 2; done;'; [ $G = 1 ] || GUARD=
sudo docker run -d --name $C --hostname kafka-0.kafka.bluesky.svc.cluster.local -e CLUSTER_ID=oqu8G8-1SRayKcSkQddZKg -e KAFKA_HEAP_OPTS="-Xms384m -Xmx384m" -v $D:/data -v $PWD/deploy/k8s/kafka/server.properties:/config/server.properties:ro --entrypoint bash apache/kafka:4.4.0 -c "$GUARD /opt/kafka/bin/kafka-storage.sh format --ignore-formatted --cluster-id \"\$CLUSTER_ID\" --config /config/server.properties && exec /opt/kafka/bin/kafka-server-start.sh /config/server.properties" >/dev/null
B=kafka-0.kafka.bluesky.svc.cluster.local:9092
k() { sudo docker exec -i -e KAFKA_HEAP_OPTS=-Xmx96m $C /opt/kafka/bin/$1 --bootstrap-server $B "${@:2}"; }
ready() { for i in $(seq 40); do k kafka-topics.sh --list >/dev/null 2>&1 && return 0; sleep 1; done; return 1; }
sz() { sudo stat -c %s $D/kafka/__cluster_metadata-0/00000000000000000000.log; }
ready; k kafka-topics.sh --create --topic jetstream.events --partitions 3 --config flush.messages=1 >/dev/null 2>&1; seq 3000 | k kafka-console-producer.sh --topic jetstream.events >/dev/null 2>&1
for r in $(seq $N); do
  (seq 100000 | sed 's/$/xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx/' | timeout 15 sudo docker exec -i -e KAFKA_HEAP_OPTS=-Xmx96m $C /opt/kafka/bin/kafka-console-producer.sh --bootstrap-server $B --topic jetstream.events >/dev/null 2>&1) &
  end=$((SECONDS+35)); t=""; exits=0
  while [ $SECONDS -lt $end ]; do sudo sh -c "for b in 1M 4K; do dd if=/dev/zero bs=\$b >> $D/fill; done" 2>/dev/null
    [ "$(sudo docker inspect -f '{{.State.Running}}' $C)" = true ] || { exits=$((exits+1)); t="$t $(sz)"; sudo docker start $C >/dev/null; }; sleep 1; done
  sudo rm -f $D/fill; wait
  for i in 1 2 3 4; do [ "$(sudo docker inspect -f '{{.State.Running}}' $C)" = true ] || sudo docker start $C >/dev/null; ready && break; done
  T=$(k kafka-topics.sh --list 2>/dev/null | tr '\n' ' '); echo "id=$I guard=$G round=$r exits=$exits metalog:$t -> $(sz) topics=[$T]"
  [ -n "$T" ] || { echo "LOST id=$I guard=$G round=$r"; break; }
done
