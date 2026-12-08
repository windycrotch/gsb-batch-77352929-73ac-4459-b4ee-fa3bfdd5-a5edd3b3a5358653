package topology

import (
	"github.com/sydnash/lotou/conf"
	"github.com/sydnash/lotou/core"
	"github.com/sydnash/lotou/encoding/gob"
	"github.com/sydnash/lotou/log"
	"github.com/sydnash/lotou/network/tcp"
)

type Node struct {
	Agent core.ServiceID
	Name  string
	Epoch uint64
}

type master struct {
	*core.Skeleton
	nodesMap      map[uint64]Node           //nodeid : Node struct (current valid sessions only)
	nodeByName    map[string]uint64         // node name -> current node id (unique node identity)
	agentNode     map[core.ServiceID]uint64 // master-side agent service id -> current node id
	globalNameMap map[string]core.ServiceID
	tcpServer     *tcp.Server
	isNeedExit    bool
	nextNodeId    uint64 // monotonic, never recycled node-id allocator
	nodeEpoch     uint64 // monotonic fencing epoch per (re)registration
}

func StartMaster(ip, port string) {
	m := &master{Skeleton: core.NewSkeleton(0)}
	m.nodesMap = make(map[uint64]Node)
	m.nodeByName = make(map[string]uint64)
	m.agentNode = make(map[core.ServiceID]uint64)
	m.globalNameMap = make(map[string]core.ServiceID)
	m.nextNodeId = core.StartingNodeID
	core.StartService(&core.ModuleParam{
		N: ".router",
		M: m,
		L: 0,
	})

	if !conf.CoreIsStandalone {
		m.tcpServer = tcp.NewServer(ip, port, m.Id)
		m.tcpServer.SetAcceptWhiteIPList(conf.SlaveWhiteIPList)
		m.tcpServer.Listen()
	}
}

func (m *master) OnNormalMSG(msg *core.Message) {
	//cmd such as (registerName, getIdByName, syncName, forward ...)
	cmd := msg.Cmd
	data := msg.Data
	switch cmd {
	case core.Cmd_Forward:
		msg := data[0].(*core.Message)
		m.forwardM(msg, nil)
	case core.Cmd_RegisterName:
		id := data[0].(uint64)
		name := data[1].(string)
		m.onRegisterName(core.ServiceID(id), name)
	case core.Cmd_GetIdByName:
		name := data[0].(string)
		rid := data[1].(uint)
		id, ok := m.globalNameMap[name]
		core.DispatchGetIdByNameRet(id, ok, name, rid)
	case core.Cmd_Exit:
		m.closeAll()
	case core.Cmd_Exit_Node:
		nodeName := data[0].(string)
		m.closeNode(nodeName)
	case core.Cmd_RefreshSlaveWhiteIPList:
		ips := data[0].([]string)
		m.tcpServer.SetAcceptWhiteIPList(ips)
	default:
		log.Info("Unknown command for master: %v", cmd)
	}
}

// onRegisterNode handles a node registration. The node NAME is the stable
// identity: at any instant one name maps to exactly one valid node id and one
// connection. A registration from a new connection for a name that still has a
// live (old) session atomically supersedes it — the old node id and all names
// it registered are reclaimed and NameDeleted is broadcast before the new
// session is installed. Node ids are monotonic and never recycled, so a stale
// message carrying an old node id can never be routed to a new connection.
//
// All calls run on the master .router service goroutine, so the map mutations
// below are serialized with disconnect handling.
func (m *master) onRegisterNode(src core.ServiceID, nodeName string) {
	if oldID, ok := m.nodeByName[nodeName]; ok {
		old := m.nodesMap[oldID]
		if old.Agent == src {
			// Idempotent re-registration on the same connection.
			log.Info("register node idempotent: nodeId: %v, nodeName: %v", oldID, nodeName)
			m.replyRegisterNodeRet(src, oldID)
			return
		}
		// Reconnect cross race: new connection registers while the old
		// connection's close has not been processed yet. Fence the old session
		// now; the later AGENT_CLOSED for old.Agent becomes a stale no-op.
		log.Warn("node %v re-register from new agent %v while old agent %v still tracked; superseding old session %v",
			nodeName, src, old.Agent, oldID)
		m.reclaimNodeLocked(oldID, "superseded by re-register")
	}

	nodeId := m.allocNodeID()
	m.nodeEpoch++
	m.nodesMap[nodeId] = Node{
		Agent: src,
		Name:  nodeName,
		Epoch: m.nodeEpoch,
	}
	m.nodeByName[nodeName] = nodeId
	m.agentNode[src] = nodeId
	log.Info("register node: nodeId: %v, epoch: %v, nodeName: %v, agent: %v", nodeId, m.nodeEpoch, nodeName, src)
	m.replyRegisterNodeRet(src, nodeId)
}

func (m *master) replyRegisterNodeRet(src core.ServiceID, nodeId uint64) {
	msg := core.NewMessage(core.INVALID_SERVICE_ID, core.INVALID_SERVICE_ID, core.MSG_TYPE_NORMAL, core.MSG_ENC_TYPE_NO, 0, core.Cmd_RegisterNodeRet, nodeId)
	sendData := gob.Pack(msg)
	m.RawSend(src, core.MSG_TYPE_NORMAL, tcp.AGENT_CMD_SEND, sendData)
}

// allocNodeID allocates a fresh node number from a monotonic counter. The
// service-id wire format reserves 16 bits for the node id, so ids stay in
// [StartingNodeID, 65535]; they are never returned to a recycle pool because
// reuse would let stale bindings/messages reach a different connection.
func (m *master) allocNodeID() uint64 {
	id := m.nextNodeId
	m.nextNodeId++
	if m.nextNodeId > 0x10000 {
		log.Error("master node id space exhausted (16-bit); registrations beyond this point may collide")
	}
	return id
}

// reclaimNodeLocked removes one node session from every index and deletes all
// global names whose service ids encode that node id, broadcasting
// NameDeleted to the remaining nodes. It returns the reclaimed NodeInfos.
func (m *master) reclaimNodeLocked(nodeId uint64, reason string) []core.NodeInfo {
	node, ok := m.nodesMap[nodeId]
	if !ok {
		return nil
	}
	delete(m.nodesMap, nodeId)
	if cur, ok := m.nodeByName[node.Name]; ok && cur == nodeId {
		delete(m.nodeByName, node.Name)
	}
	delete(m.agentNode, node.Agent)

	deleted := []core.NodeInfo{}
	for name, id := range m.globalNameMap {
		if core.ParseNodeId(id) == nodeId {
			log.Warn("service name deleted: reason: %v, name: %v, id: %v", reason, name, id)
			deleted = append(deleted, core.NodeInfo{Name: name, Id: id})
			delete(m.globalNameMap, name)
		}
	}
	if len(deleted) > 0 {
		data := make([]interface{}, len(deleted))
		for i, d := range deleted {
			data[i] = d
		}
		m.distributeM(core.Cmd_NameDeleted, data...)
	}
	return deleted
}

func (m *master) onRegisterName(serviceId core.ServiceID, serviceName string) {
	m.globalNameMap[serviceName] = serviceId
	m.distributeM(core.Cmd_NameAdd, core.NodeInfo{Name: serviceName, Id: serviceId})
}

func (m *master) onGetIdByName(src core.ServiceID, name string, rId uint) {
	id, ok := m.globalNameMap[name]
	msg := core.NewMessage(core.INVALID_SERVICE_ID, core.INVALID_SERVICE_ID, core.MSG_TYPE_NORMAL, core.MSG_ENC_TYPE_NO, 0, core.Cmd_GetIdByNameRet, id, ok, name, rId)
	sendData := gob.Pack(msg)
	m.RawSend(src, core.MSG_TYPE_NORMAL, tcp.AGENT_CMD_SEND, sendData)
}

func (m *master) OnSocketMSG(msg *core.Message) {
	//src is slave's agent's serviceid
	src := msg.Src
	//cmd is socket status
	cmd := msg.Cmd
	//data[0] is a gob encode with message
	data := msg.Data
	//it's first encode value is cmd such as (registerNode, regeisterName, getIdByName, forward...)
	if cmd == tcp.AGENT_DATA {
		sdata, err := gob.Unpack(data[0].([]byte))
		if err != nil {
			m.SendClose(src, false)
			return
		}
		slaveMSG := sdata.([]interface{})[0].(*core.Message)
		scmd := slaveMSG.Cmd
		array := slaveMSG.Data
		switch scmd {
		case core.Cmd_RegisterNode:
			nodeName := array[0].(string)
			m.onRegisterNode(src, nodeName)
		case core.Cmd_RegisterName:
			serviceId := array[0].(uint64)
			serviceName := array[1].(string)
			// Fence: a name registration arriving on an unknown/superseded
			// agent connection (e.g. a delayed frame from the old connection
			// after reconnect) must not mutate the global name index.
			if _, ok := m.agentNode[src]; !ok {
				log.Warn("ignore RegisterName(%v) from fenced/unknown agent %v", serviceName, src)
				break
			}
			m.onRegisterName(core.ServiceID(serviceId), serviceName)
		case core.Cmd_GetIdByName:
			name := array[0].(string)
			rId := array[1].(uint)
			m.onGetIdByName(src, name, rId)
		case core.Cmd_Forward:
			//find correct agent and send msg to that node.
			forwardMsg := array[0].(*core.Message)
			m.forwardM(forwardMsg, data[0].([]byte))
		case core.Cmd_Exit:
			m.closeAll()
		case core.Cmd_Exit_Node:
			nodeName := array[0].(string)
			m.closeNode(nodeName)
		case core.Cmd_RefreshSlaveWhiteIPList:
			ips := array[0].([]string)
			m.tcpServer.SetAcceptWhiteIPList(ips)
		}
	} else if cmd == tcp.AGENT_CLOSED {
		// Agent (TCP connection) disconnected. Route the close through the
		// agent->node index and only reclaim when this agent is still the
		// CURRENT connection of its node. A close for an old connection that
		// was already superseded by a reconnecting registration is a stale
		// event and must not touch the new session.
		nodeId, hasFind := m.agentNode[src]
		if !hasFind {
			// Defensive fallback for entries created before the agent index.
			for id, v := range m.nodesMap {
				if v.Agent == src {
					nodeId = id
					hasFind = true
				}
			}
		}
		if !hasFind {
			return
		}
		node, exists := m.nodesMap[nodeId]
		if !exists || node.Agent != src {
			log.Info("ignore stale close for agent %v (node %v already superseded)", src, nodeId)
			return
		}

		// Atomically reclaim the node id and ALL global names it registered,
		// broadcasting NameDeleted so peers drop cached bindings immediately.
		m.reclaimNodeLocked(nodeId, "connection closed")

		if len(m.nodesMap) == 0 && m.isNeedExit {
			core.SendCloseToAll()
		}
	}
}

func (m *master) distributeM(cmd core.CmdType, data ...interface{}) {
	for _, node := range m.nodesMap {
		msg := &core.Message{}
		msg.Cmd = core.Cmd_Distribute
		msg.Data = append(msg.Data, cmd)
		msg.Data = append(msg.Data, data...)
		sendData := gob.Pack(msg)
		m.RawSend(node.Agent, core.MSG_TYPE_NORMAL, tcp.AGENT_CMD_SEND, sendData)
	}
	core.DistributeMSG(m.Id, cmd, data...)
}

func (m *master) closeNode(nodeName string) {
	for _, node := range m.nodesMap {
		if node.Name == nodeName {
			msg := &core.Message{}
			msg.Cmd = core.Cmd_Exit
			sendData := gob.Pack(msg)
			m.RawSend(node.Agent, core.MSG_TYPE_NORMAL, tcp.AGENT_CMD_SEND, sendData)
		}
	}
}

func (m *master) closeAll() {
	m.isNeedExit = true
	for _, node := range m.nodesMap {
		msg := &core.Message{}
		msg.Cmd = core.Cmd_Exit
		sendData := gob.Pack(msg)
		m.RawSend(node.Agent, core.MSG_TYPE_NORMAL, tcp.AGENT_CMD_SEND, sendData)
	}
	if len(m.nodesMap) == 0 {
		core.SendCloseToAll()
	}
}

func (m *master) forwardM(msg *core.Message, data []byte) {
	nodeId := core.ParseNodeId(core.ServiceID(msg.Dst))
	isLcoal := core.CheckIsLocalServiceId(core.ServiceID(msg.Dst))
	//log.Debug("master forwardM is send to master: %v, nodeid: %d", isLcoal, nodeId)
	if isLcoal {
		core.ForwardLocal(msg)
		return
	}
	node, ok := m.nodesMap[nodeId]
	if !ok {
		log.Debug("node:%v is disconnected.", nodeId)
		return
	}
	//if has no encode data, encode it first.
	if data == nil {
		ret := &core.Message{
			Cmd: core.Cmd_Forward,
		}
		ret.Data = append(ret.Data, msg)
		data = gob.Pack(ret)
	}
	m.RawSend(node.Agent, core.MSG_TYPE_NORMAL, tcp.AGENT_CMD_SEND, data)
}

func (m *master) OnDestroy() {
	if m.tcpServer != nil {
		m.tcpServer.Close()
	}
	for _, v := range m.nodesMap {
		m.SendClose(v.Agent, false)
	}
}
