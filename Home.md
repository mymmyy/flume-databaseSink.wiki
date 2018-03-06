Welcome to the flume-databaseSink wiki!

---
title: flume-databaseSink
tags: flume,database,sink
grammar_cjkRuby: true
---

# 背景简介
## Apache flume
> Apache flume是高可用的，高可靠的，分布式的海量日志采集、聚合和传输的系统，Flume支持在日志系统中定制各类数据发送方，用于收集数据；同时，Flume提供对数据进行简单处理，并写到各种数据接受方（可定制）的能力。

> 它每个节点称为agent，每个agent由三部分组成：source、channel、sink
> ==source== 作为数据收集源。收集源的几种收集方式如：file、AvroSource、ExecSource、HttpSource等等以及可以自定义source
> ==channel== 作为每个agent内部缓冲通道，负责将source收集的数据缓存并且传输到sink中。channel类型也有memory（内存）、fileChannel（文件）和自定义的channel。
> ==sink==作为收集的数据的出口。可以让数据流向不同地方，流向不同地方则有不同的sink实现，如：HDFSSink、KafkaSink、AvroSink、HttpSink等等以及自定的sink



它完全**支持分布式和内部集群（sink集群）**。实际上可以看作一个**消息队列缓冲**模型，使用上完全是==生产者-消费者==模型


**典型的使用模型**

![汇聚模型](blob:http://markdown.xiaoshujiang.com/6d5fb18b-3761-4580-95d7-ebd45b7b16df)

![多消费者模型](blob:http://markdown.xiaoshujiang.com/4b60b45f-909b-4dc6-af06-19e57ba01ed8)

以上为最简单简介，source、channel、sink的类型有很多，这里并没有完全举例，可以看官方文档：http://flume.apache.org/FlumeUserGuide.html

# 下载使用
下载==flume1.7.0==版本。1.8.0版本需要jdk1.8的支持。1.6.0及以前版本不支持==TailDirSource==
下载地址：http://www.apache.org/dist/flume/1.7.0/
## 目录结构说明
自定义jar包管理说明：
+ 第一种、可以直接把相关jar包放在lib中
+ 第二种、官方建议，在flume目录下新建一个plugins.d的文件夹，在里面规划目录结构放置自定义jar及依赖jar以及本地依赖库

![官方建议自定义jar管理方式](blob:http://markdown.xiaoshujiang.com/d50af822-1073-4626-ad59-cf83c35dc83f)
  
  ## 使用说明
  
  + 启动flume需要指定配置文件
  + 所说的flume是flume-ng，老版本flume-og基本没有使用
  + TailDirSource不支持window上运行（若要支持，需改源码）
  + 分布式部署和单机部署下方均有说明
  + flume是一个java进程
  + flume相对于ELK（Elasticsearch , Logstash, Kibana）组件中的Logstash
	  + 内部模型类似
	  + flume扩展性更强一些，而 Logstash中的功能组件更为集成，配置更为简洁
	  + flume三个组件缺一不可，需 一 一 配置，较为繁琐
	  + flume使用场景针对性较强，Logstash使用更为通用
	  + 两者都可以配合其他组件（flume也有ElasticsearchSink组件）使用
	  + flume较Logstash线程更为轻量
  
  # 项目功能说明
  终极目的是把flume收集的数据，经过处理后存到数据库，即使用数据库作为sink。由于flume没有数据库持久化的sink模块，所以自定义了一个。
  
  ## 架构说明
![基础分布式架构](blob:http://markdown.xiaoshujiang.com/8235dd4f-b65f-42a2-b055-8a113b8363b6)
   + 远程可实时采集日志文件数据，汇聚到本地的flume中进行处理，然后通过自定义的sink进行数据库持久化
   + 采集端
	   + 使用==TailDir Source==，可以监控一个文件夹内任意匹配正则表达式文件名的日志文件，支持每个文件设置headKey，从而对监控的文件进行分类，便于sink分类处理。
   + 分布式数据通信通过flume自身的AvroSink，使用avro协议进行数据传输到一端的flume，一端的flume则使用AvroSource接收数据
   + 汇聚点的上的flume的sink使用自定义的sink。读取channel中的数据，对数据一条一条分类处理（通过TailDir Source中配置的headKey分类处理），最后把处理结果持久化到数据库
   + 数据库使用dpcp连接池：通过汇聚点上的flume的启动配置文件进行配置数据库连接信息

## 宝石项目嵌入该架构说明

![宝石猎人分布式实时日志采集架构](blob:http://markdown.xiaoshujiang.com/4751330e-daa8-41d2-9eff-461a4cbd466d)

+ 日志采用log4j打印：打印JSON格式数据或自定义日志格式数据-->方便日志分析即可
	+ 需要考虑：高并发日志打印
		+ 解决方案：
			+ 代码层面：1.使用一个缓存队列。生产者消费者模型；2.多线程
			+ log4j层面：使用log4j自己本身的IO缓冲区

+ mysqlSink使用策略模式：根据设置不同的headKey，使用不同的数据处理策略，最后持久化到数据库

# flume架构部署说明
## 【宝石猎人分布式实时日志采集架构】图中Agent1的设计
==source==：TailDirSource。具体配置参数参考官方文档。
==channel==：memory。可以实现高速吞吐。
==sink==：AvroSink。网络通信。配置参数参考官方文档。
>配置：在flume目录下的conf目录中新建一个文件：g01-taildir-avro.conf
 标注为（必须）的是必须配置项，其他项都有默认值
  
  ````markdown
```[g01-taildir-avro.conf]
# 先定义好source、channel、sink
agent1.sources=source1  
agent1.channels=channel1  
agent1.sinks=avroSink  
  
# describe/configure source1 
# 定义source类型（必须）
agent1.sources.source1.type = TAILDIR
# 定义source对应的channel（必须）
agent1.sources.source1.channels = channel1
# 是否在文件未写在位置文件的情况下跳过该位置到末尾
agent1.sources.source1.channels.skipToEnd = false
# 设置断点续传时，用JSON格式记录下每一个监控的文件的inode、绝对路径和最后一个位置。
agent1.sources.source1.positionFile = ./taildir_position.json
# throught Space-separated list file dir which will been tail
# 设置的多个文件监控组，空格分开（必须）
agent1.sources.source1.filegroups = f1 f2
# define f1 info.
# 定义文件监控组f1的信息：监控文件的名称（可通过正则表达式设置，
# 若监控的文件会滚动生成，则不要在文件名后再加*，否则该文件滚动重
# 命名后会被重复监控，导致重复读取。若一定要加*，则需要修改源码可
# 以实现）（必须）
agent1.sources.source1.filegroups.f1 = /usr/local/apache-tomcat-7.0.85/logs/statistic/gem_accountChange*.log
# 定义文件监控组f1对应的headKey，这里实际上是key-value的形式，
# 可以有多个key-value。这里key名称（headerKey1）对应自定义sink
# 中分类依据，所以需要对应上，且其他文件监控组都使用这个key值来作为
# 不同分类区分
agent1.sources.source1.headers.f1.headerKey1 = accountChange
agent1.sources.source1.filegroups.f2 = /usr/local/apache-tomcat-7.0.85/logs/statistic/gem_flumeTest*.log
agent1.sources.source1.headers.f2.headerKey1 = flumeTest
# Whether to add a header storing the absolute path filename.
agent1.sources.source1.fileHeader = true
  
  
# use a channel which buffers events in memory  
# type:memory or file is to temporary to save buffer data which is sink using 
# 配置channel
agent1.channels.channel1.type=memory  
# 容量
agent1.channels.channel1.capacity = 1000
# 通道从一个源接收到的最大记录数，或者每次事务的接收最大记录数
agent1.channels.channel1.transactionCapacity = 100

# 定义sink，这里类型使用avro
agent1.sinks.avroSink.type=avro
# 定义sink的连接的channel
agent1.sinks.avroSink.channel=channel1
# 定义通信另一端的主机、端口
agent1.sinks.avroSink.hostname=192.168.216.201
agent1.sinks.avroSink.port=4545
# 定义每次提交事务提交的记录数
agent1.sinks.avroSink.batch-size=100
```
````

> 这个flume的配置文件配置好后，启动命令：进入flume目录下的bin中（或者配置Flume_HOME）
```markdown
./flume-ng agent -c ../conf -f ../conf/g01-taildir-avro.conf -n agent1 -Dflume.root.logger=INFO,console
```
> 参数意思：设置启动conf配置文件目录，配置文件名；设置启动的agent名称：agent1；设置打印日志

> **配置注意**：channel中的capacity和transactionCapacity以及sink中的batch-size的值的大小关系应该遵循：
> **capacity >= transactionCapacity >= batch-size**。否则将会出错



## 【宝石猎人分布式实时日志采集架构】图中Agent4的设计：
==source==：**AvroSource**。具体配置参数参考官方文档。
==channel==：**memory**。可以实现高速吞吐。
==sink==：自定义的sink的执行类全名：**com.xs.fun.sink.BaseAdminMysqlSink**。配置参数可完全由自己定义，程序中将可以获取所有配置sink的参数值
>配置：在flume目录下的conf目录中新建一个文件：avro-g01-flume-sink.conf
 标注为（必须）的是必须配置项，其他项都有默认值
 
 完整配置：
 ````markdown
```【avro-g01-flume-sink.conf】
# 定义source、channel、sink名称
agent1.sources=source1
agent1.channels=channel1
agent1.sinks=account-change-sink
  
# describe/configure source1  
# type:avro is through net-protocal-transport to collect logData  
# 定义source，这里应与传输者定义的avroSink配置相对应。即绑定、监听对应端口
agent1.sources.source1.type = avro
agent1.sources.source1.channels = channel1
agent1.sources.source1.bind = 192.168.216.201
agent1.sources.source1.port = 4545
  
# use a channel which buffers events in memory  
# type:memory or file is to temporary to save buffer data which is sink using  
agent1.channels.channel1.type=memory  
agent1.channels.channel1.capacity=1000  
agent1.channels.channel1.transactionCapacity=100  

# 定义sink的配置信息，除type和channel必须之外，其他配置参数值都可根据程序需要进行配置。
# describe sink. there are using account-change-sink that is a jar  
agent1.sinks.account-change-sink.type=com.xs.fun.sink.BaseAdminMysqlSink 
agent1.sinks.account-change-sink.channel=channel1  
agent1.sinks.account-change-sink.batchSize=100 
agent1.sinks.account-change-sink.jdbcUrl=jdbc:mysql://localhost:3306/g01_admin
agent1.sinks.account-change-sink.driverClassName=com.mysql.jdbc.Driver
agent1.sinks.account-change-sink.username=root  
agent1.sinks.account-change-sink.password=123456  
agent1.sinks.account-change-sink.initialSize=  
agent1.sinks.account-change-sink.maxActive=
agent1.sinks.account-change-sink.maxIdle=  
agent1.sinks.account-change-sink.minIdle=  
agent1.sinks.account-change-sink.maxWait=
```
````

> 这个flume的配置文件配置好后，启动命令：进入flume目录下的bin中（或者配置Flume_HOME）
```markdown
./flume-ng agent -c ../conf -f ../conf/avro-g01-flume-sink.conf -n agent1 -Dflume.root.logger=INFO,console
```
>参数意思：设置启动conf配置文件目录，配置文件名；设置启动的agent名称：agent1；设置打印日志


到此，分布式的flume采集即部署完毕。注意启动优先级应该先启动 汇聚点上的flume


### 部署单机版flume说明
> 若要部署单机版的flume也把采集的数据经过处理然后持久化数据库，则可以把两个配置文件内容合并：
> ==g01-taildir-avro.conf==中配置的sink换成==avro-g01-flume-sink.conf==的sink即可，其他配置丢弃，则可以部署一个单机版的flume。

# 本架构中flume使用注意点
+ TailDirSource：监控指定文件，实时跟踪。可靠在于，文件滚动也不会丢失数据，因为会周期性的记录每个文件的最后读取位置，若因为某种原因停止或关闭flume，可从现有位置重新跟踪最后一个读取位置



## 自定义sink架构及使用说明
### 架构
![自定义sink的代码架构及使用方式](blob:http://markdown.xiaoshujiang.com/911a826e-b6e5-4083-b43a-c3d50491fe38)

### 使用说明
添加日志数据处理器步骤：
+ 1.在AbstractEventProcessor中添加使用到的数据表名，并把对应的实体类放到com.xs.fun.base.bo包下
+ 2.定义一个processor类并继承AbstractEventProcessor（如【自定义sink的代码架构及使用方式】图中两个实现类一样），然后实现eventProcess()方法。该方法真实处理由headKey指定的类型数据。数据会由BaseAdminMysqlSink指派，只要在HeadKeyAndProcessorRegister中指定了headkey就可以有数据派过来处理
+ 3.在HeadKeyAndProcessorRegister.java中添加一个headkey-processor对应关系值
+ 4.打包放到对应flume服务器的flume目录下的plugins.d的对应项目的lib文件夹内

> 注：架构目前支持扩展，并且扩展方式较为简单，不过各类依赖仍然较强，配置的约束力仍然较强，日后有时间将进行改造

> 注：若有依赖其他jar包，需要把对应jar放到对应flume服务器的flume目录下的plugins.d的对应项目的libext文件夹内

> 知道：每个processor都是以单例模式在运行

## 日志打印

+ log4j配置文件中定义不同的打印类型、不同的打印模式、文件滚动模式、文件名
+ 通过BlockingQueue做代码层面缓冲
+ 根据缓冲区数据量大小进行线程数分配和线程回收

