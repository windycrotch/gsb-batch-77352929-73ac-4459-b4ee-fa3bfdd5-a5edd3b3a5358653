# lotou



lotou是一个基于golang的轻量级游戏服务器框架，主要对游戏内部的消息传递进行了封装，方便多服务、多节点游戏开发。
一些关于lotou的介绍可以看我的相关博文[lotou介绍](http://blog.csdn.net/sydnash/article/details/66033983)


如果有兴趣，可以联系我
QQ：157621271
wechat：daijun_1234  
golang&lotou 交流群号：362112175    欢迎达人进来分享技术

申请请写lotou  

a golang game server framework

I want write it as a game server.

lotou模仿了一部分skynet的模式，服务分为多个service，service之间通过消息进行通信，不会进行
直接的函数调用。目前通过core对消息进行转发，每一个service都有一个chan用于接收core转发的消
息。

## encoding

encoding is used to encode and decode socket message, here provide to encode type:  
1. a binary encode like go's json, but it encode a struct to binary, and decode from binary stream.  
2. a gob encode, it encode each value's type, can auto parse to interface{} of that type.  

### binary
binary用于进行二进制编码，主要用户客户端、服务器通信。
使用方式和golang的json有点类似。
 [useage](https://github.com/sydnash/lotou/blob/master/encoding/binary/binary_test.go)

### gob
gob用于实现服务节点间的通信，由于服务间的通信有可能在本机有可能跨节点，
本地消息通信不需要进行编码，跨节点通信的时候则需要进行编码。gob会同时将
数据的类型和值编码到package中，这样就不需要对消息进行注册，不过消息中的
结构体类型必须先注册到gob中进行，为了保证struct的ID一致，每一个节点都要
使用相同的顺序注册所有结构体。

目前对于slice、map的编码不够高效，为了可以编解码[]interface{}类型的slice，
目前会对slice每一个元素都对类型进行编码，希望可以根据elem类型进行适当的
调整。

内部使用reflect实现。
 [useage](https://github.com/sydnash/lotou/blob/master/encoding/gob/type_test.go)
	
## log

log模块用于打印调试和错误信息，目前使用的是异步打印方式，暂不支持同步打印，这种模式会在程序panic的时候有些关键信息无法打印出来，还在考虑是否换为同步打印模式。

##network

network模块实现了一个基于tcp的server和client，暂时还未加入心跳机制，client会在需要发送数据的时候自动建立tcp连接。

## core

core提供service之间通信的桥梁，所有的service都会在core进行注册，然后service之间通过core.send进行消息发送。

## topology

topology，用于支持拓扑结构的服务器，一个master和N个slave，master会作为数据交互中心，不同logic主机上的消息会通过  master进行中转。
目前可以通过slave master模块，使节点可以给本地节点的服务注册全局名字，可以通过全局名字获取服务ID，同时对发送给非
本地节点的消息进行转发。

# 集群注册一致性（已修复并补充样例/测试）

`topology` 包新增了一套带会话栅栏（节点名唯一身份 + 单调不复用 nodeID +
epoch + 连接级 fencing）的集群状态机与真实 TCP 主/从栈
（`ClusterRegistry` / `ClusterMaster` / `ClusterNode`），保证：

- 同一节点名任一时刻只对应一个有效节点编号；
- 节点断连后其全部全局服务名立即不可查、不可转发（200×50 规模实测
  回收约 6ms，SLA 为 1s）；
- 重连重登记获得全新 nodeID/epoch，旧编号残留消息被主节点拒绝、
  不会投递到新连接；断连回收与重连注册并发时最终收敛到“新连接有效、
  旧连接全部失效”；
- 主节点按“停止接受新注册 → 通知从节点退出 → 关闭监听”有序停机，
  5s 内完成且无遗留连接；200×50 按名查询实测 P95≈1ms、P99≈1.5ms
  （SLA 20ms / 50ms）。

可重复运行的本地多节点样例：

```bash
go run ./cmd/lotou-cluster demo      # 正常注册/断连回收/重连恢复/并发交叉/有序停机 六步场景
bash scripts/run_demo.sh               # 脚本入口，失败即非零退出
go run ./cmd/lotou-cluster bench      # 200 节点 x 50 服务名规模与 SLA 报告
go test ./topology/ -count=1         # 全部一致性与规模测试
go test -race ./topology/            # 竞态检测
```

多进程模式（三个终端）：

```bash
go run ./cmd/lotou-cluster master --addr 127.0.0.1:19100
go run ./cmd/lotou-cluster node   --master 127.0.0.1:19100 --name node-1 --names 5
go run ./cmd/lotou-cluster node   --master 127.0.0.1:19100 --name node-2 --names 5
```

`node` 模式内置断线巡检，连接丢失后自动以同一节点名重连、获取新
nodeID/epoch 并重新登记全部名字；`master` 收到 Ctrl-C/SIGTERM 后执行
三阶段有序停机。设计细节、状态流转与测试映射见
[docs/cluster-consistency.md](docs/cluster-consistency.md)。旧的
`StartMaster/StartSlave`（lotou-gob 旧线协议）路径也已按相同栅栏原则加固。

