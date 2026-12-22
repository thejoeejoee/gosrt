package live

import (
	"container/list"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/datarhei/gosrt/circular"
	"github.com/datarhei/gosrt/congestion"
	"github.com/datarhei/gosrt/packet"
)

// ReceiveConfig is the configuration for the liveRecv congestion control
type ReceiveConfig struct {
	InitialSequenceNumber circular.Number
	PeriodicACKInterval   uint64 // microseconds
	PeriodicNAKInterval   uint64 // microseconds
	// LossMaxTTL is the packet reorder tolerance (SRTO_LOSSMAXTTL): a gap is reported as lost
	// only after this many newer packets arrived without filling it. 0 = report at once.
	LossMaxTTL uint32
	OnSendACK  func(seq circular.Number, light bool)
	OnSendNAK  func(list []circular.Number)
	OnDeliver  func(p packet.Packet)
}

// receiver implements the Receiver interface
type receiver struct {
	maxSeenSequenceNumber       circular.Number
	lastACKSequenceNumber       circular.Number
	lastDeliveredSequenceNumber circular.Number
	packetList                  *list.List
	lock                        sync.RWMutex

	nPackets uint

	periodicACKInterval uint64 // config
	periodicNAKInterval uint64 // config
	lossMaxTTL          uint32 // config
	rtt                 uint64 // microseconds, smoothed round-trip time

	// gaps not reported yet: they may be reordering, not loss (SRTO_LOSSMAXTTL)
	pendingLoss []pendingLoss

	lastPeriodicACK uint64
	lastPeriodicNAK uint64

	avgPayloadSize  float64 // bytes
	avgLinkCapacity float64 // packets per second

	probeTime    time.Time
	probeNextSeq circular.Number

	statistics congestion.ReceiveStats

	rate struct {
		last   uint64 // microseconds
		period uint64

		packets      uint64
		bytes        uint64
		bytesRetrans uint64

		packetsPerSecond float64
		bytesPerSecond   float64

		pktLossRate float64
	}

	sendACK func(seq circular.Number, light bool)
	sendNAK func(list []circular.Number)
	deliver func(p packet.Packet)
}

// NewReceiver takes a ReceiveConfig and returns a new Receiver
func NewReceiver(config ReceiveConfig) congestion.Receiver {
	r := &receiver{
		maxSeenSequenceNumber:       config.InitialSequenceNumber.Dec(),
		lastACKSequenceNumber:       config.InitialSequenceNumber.Dec(),
		lastDeliveredSequenceNumber: config.InitialSequenceNumber.Dec(),
		packetList:                  list.New(),

		periodicACKInterval: config.PeriodicACKInterval,
		periodicNAKInterval: config.PeriodicNAKInterval,
		rtt:                 100_000, // as the connection's initial RTT
		lossMaxTTL:          config.LossMaxTTL,

		avgPayloadSize: 1456, //  5.1.2. SRT's Default LiveCC Algorithm

		sendACK: config.OnSendACK,
		sendNAK: config.OnSendNAK,
		deliver: config.OnDeliver,
	}

	if r.sendACK == nil {
		r.sendACK = func(seq circular.Number, light bool) {}
	}

	if r.sendNAK == nil {
		r.sendNAK = func(list []circular.Number) {}
	}

	if r.deliver == nil {
		r.deliver = func(p packet.Packet) {}
	}

	r.rate.last = 0
	r.rate.period = uint64(time.Second.Microseconds())

	return r
}

func (r *receiver) Stats() congestion.ReceiveStats {
	r.lock.Lock()
	defer r.lock.Unlock()

	r.statistics.BytePayload = uint64(r.avgPayloadSize)
	r.statistics.MbpsEstimatedRecvBandwidth = r.rate.bytesPerSecond * 8 / 1024 / 1024
	r.statistics.MbpsEstimatedLinkCapacity = r.avgLinkCapacity * packet.MAX_PAYLOAD_SIZE * 8 / 1024 / 1024
	r.statistics.PktLossRate = r.rate.pktLossRate

	return r.statistics
}

func (r *receiver) PacketRate() (pps, bps, capacity float64) {
	r.lock.Lock()
	defer r.lock.Unlock()

	pps = r.rate.packetsPerSecond
	bps = r.rate.bytesPerSecond
	capacity = r.avgLinkCapacity

	return
}

func (r *receiver) Flush() {
	r.lock.Lock()
	defer r.lock.Unlock()

	r.packetList = r.packetList.Init()
}

func (r *receiver) Push(pkt packet.Packet) {
	r.lock.Lock()
	defer r.lock.Unlock()

	if pkt == nil {
		return
	}

	// This is not really well (not at all) described in the specs. See core.cpp and window.h
	// and search for PUMASK_SEQNO_PROBE (0xF). Every 16th and 17th packet are
	// sent in pairs. This is used as a probe for the theoretical capacity of the link.
	if !pkt.Header().RetransmittedPacketFlag {
		probe := pkt.Header().PacketSequenceNumber.Val() & 0xF
		if probe == 0 {
			r.probeTime = time.Now()
			r.probeNextSeq = pkt.Header().PacketSequenceNumber.Inc()
		} else if probe == 1 && pkt.Header().PacketSequenceNumber.Equals(r.probeNextSeq) && !r.probeTime.IsZero() && pkt.Len() != 0 {
			// The time between packets scaled to a fully loaded packet
			diff := float64(time.Since(r.probeTime).Microseconds()) * (packet.MAX_PAYLOAD_SIZE / float64(pkt.Len()))
			if diff != 0 {
				// Here we're doing an average of the measurements.
				r.avgLinkCapacity = 0.875*r.avgLinkCapacity + 0.125*1_000_000/diff
			}
		} else {
			r.probeTime = time.Time{}
		}
	} else {
		r.probeTime = time.Time{}
	}

	r.nPackets++

	pktLen := pkt.Len()

	r.rate.packets++
	r.rate.bytes += pktLen

	r.statistics.Pkt++
	r.statistics.Byte += pktLen

	//pkt.PktTsbpdTime = pkt.Timestamp + r.delay
	if pkt.Header().RetransmittedPacketFlag {
		r.statistics.PktRetrans++
		r.statistics.ByteRetrans += pktLen

		r.rate.bytesRetrans += pktLen
	}

	//  5.1.2. SRT's Default LiveCC Algorithm
	r.avgPayloadSize = 0.875*r.avgPayloadSize + 0.125*float64(pktLen)

	if pkt.Header().PacketSequenceNumber.Lte(r.lastDeliveredSequenceNumber) {
		// Too old, because up until r.lastDeliveredSequenceNumber, we already delivered
		r.statistics.PktBelated++
		r.statistics.ByteBelated += pktLen

		r.statistics.PktDrop++
		r.statistics.ByteDrop += pktLen

		return
	}

	if pkt.Header().PacketSequenceNumber.Lt(r.lastACKSequenceNumber) {
		// Already acknowledged, ignoring
		r.statistics.PktDrop++
		r.statistics.ByteDrop += pktLen

		return
	}

	if pkt.Header().PacketSequenceNumber.Equals(r.maxSeenSequenceNumber.Inc()) {
		// In order, the packet we expected
		r.maxSeenSequenceNumber = pkt.Header().PacketSequenceNumber
	} else if pkt.Header().PacketSequenceNumber.Lte(r.maxSeenSequenceNumber) {
		// Out of order, is it a missing piece? put it in the correct position
		for e := r.packetList.Front(); e != nil; e = e.Next() {
			p := e.Value.(packet.Packet)

			if p.Header().PacketSequenceNumber == pkt.Header().PacketSequenceNumber {
				// Already received (has been sent more than once), ignoring
				r.statistics.PktDrop++
				r.statistics.ByteDrop += pktLen

				break
			} else if p.Header().PacketSequenceNumber.Gt(pkt.Header().PacketSequenceNumber) {
				// Late arrival, this fills a gap
				r.fillPendingLoss(pkt.Header().PacketSequenceNumber)
				r.statistics.PktBuf++
				r.statistics.PktUnique++
				r.statistics.PktLate++

				r.statistics.ByteBuf += pktLen
				r.statistics.ByteUnique += pktLen
				r.statistics.ByteLate += pktLen

				r.packetList.InsertBefore(pkt, e)

				break
			}
		}

		return
	} else {
		// Too far ahead, there are some missing sequence numbers
		from, to := r.maxSeenSequenceNumber.Inc(), pkt.Header().PacketSequenceNumber.Dec()
		if r.lossMaxTTL == 0 {
			// immediate NAK report
			r.sendNAK([]circular.Number{from, to})
			r.countLoss(from, to)
		} else {
			// SRTO_LOSSMAXTTL: with several paths (bonding) packets routinely arrive out of order.
			// Hold the gap back; it's reported only if it's still open after lossMaxTTL newer
			// packets (the periodic NAK skips it until then).
			// It's also reported before it's too late for a retransmission (expirePendingLoss).
			deadline := pkt.Header().PktTsbpdTime
			if last := r.packetList.Back(); last != nil {
				deadline = last.Value.(packet.Packet).Header().PktTsbpdTime
			}
			r.pendingLoss = append(r.pendingLoss, pendingLoss{from: from, to: to, ttl: r.lossMaxTTL, deadline: deadline})
		}

		r.maxSeenSequenceNumber = pkt.Header().PacketSequenceNumber
	}

	r.agePendingLoss()

	r.statistics.PktBuf++
	r.statistics.PktUnique++

	r.statistics.ByteBuf += pktLen
	r.statistics.ByteUnique += pktLen

	r.packetList.PushBack(pkt)
}

// pendingLoss is a gap of [from, to] (inclusive) that is not reported yet.
type pendingLoss struct {
	from, to circular.Number
	ttl      uint32 // newer packets still to wait for
	deadline uint64 // PktTsbpdTime of the last packet before the gap, 0 = none
}

func (r *receiver) countLoss(from, to circular.Number) {
	n := uint64(to.Distance(from)) + 1
	r.statistics.PktLoss += n
	r.statistics.ByteLoss += n * uint64(r.avgPayloadSize)
}

// fillPendingLoss removes seq, which just arrived, from the gaps not reported yet.
func (r *receiver) fillPendingLoss(seq circular.Number) {
	for i, g := range r.pendingLoss {
		if seq.Lt(g.from) || seq.Gt(g.to) {
			continue
		}
		parts := []pendingLoss{}
		if seq.Gt(g.from) {
			lower := g
			lower.to = seq.Dec()
			parts = append(parts, lower)
		}
		if seq.Lt(g.to) {
			upper := g
			upper.from = seq.Inc()
			parts = append(parts, upper)
		}
		r.pendingLoss = append(r.pendingLoss[:i], append(parts, r.pendingLoss[i+1:]...)...)
		return
	}
}

// agePendingLoss counts one more arrived packet against every held-back gap and reports the gaps
// that are still open after lossMaxTTL packets.
func (r *receiver) agePendingLoss() {
	if len(r.pendingLoss) == 0 {
		return
	}
	expired := []circular.Number{}
	kept := r.pendingLoss[:0]
	for _, g := range r.pendingLoss {
		if g.ttl <= 1 {
			expired = append(expired, g.from, g.to)
			r.countLoss(g.from, g.to)
			continue
		}
		g.ttl--
		kept = append(kept, g)
	}
	r.pendingLoss = kept
	if len(expired) != 0 {
		r.sendNAK(expired)
	}
}

// lossRetransmitMargin is added to the RTT for the time a retransmission needs, in microseconds.
const lossRetransmitMargin = 20_000

// expirePendingLoss reports the held-back gaps that can't wait for lossMaxTTL packets anymore: a
// retransmission requested any later wouldn't arrive before the packets are due. lossMaxTTL counts
// packets, so at a low packet rate it can take longer than the latency. A retransmission needs a round
// trip; a margin covers the tick and the sender. If even half of that isn't left, a retransmission can't
// make it anyway; such a gap is left to lossMaxTTL, so that an original that is still on its way doesn't
// trigger a useless retransmission.
//
// The smoothed RTT is used, not RTT + 4*RTTVar as for the NAK interval: on cellular paths with a large
// RTT variance that reports gaps far too early, and originals that arrive in time are retransmitted
// anyway (more retransmissions and freezes in the broadcast-over-lte lab, #98). The caller must hold
// the lock.
func (r *receiver) expirePendingLoss(now uint64) {
	if len(r.pendingLoss) == 0 {
		return
	}
	reserve := r.rtt + lossRetransmitMargin
	expired := []circular.Number{}
	kept := r.pendingLoss[:0]
	for _, g := range r.pendingLoss {
		if g.deadline > now {
			if left := g.deadline - now; left <= reserve && left >= reserve/2 {
				expired = append(expired, g.from, g.to)
				r.countLoss(g.from, g.to)
				continue
			}
		}
		kept = append(kept, g)
	}
	r.pendingLoss = kept
	if len(expired) != 0 {
		r.sendNAK(expired)
	}
}

// isPendingLoss tells whether seq is in a gap that is still held back.
func (r *receiver) isPendingLoss(seq circular.Number) bool {
	for _, g := range r.pendingLoss {
		if !seq.Lt(g.from) && !seq.Gt(g.to) {
			return true
		}
	}
	return false
}

func (r *receiver) periodicACK(now uint64) (ok bool, sequenceNumber circular.Number, lite bool) {
	r.lock.Lock()
	defer r.lock.Unlock()

	// 4.8.1. Packet Acknowledgement (ACKs, ACKACKs)
	if now-r.lastPeriodicACK < r.periodicACKInterval {
		if r.nPackets >= 64 {
			lite = true // Send light ACK
		} else {
			return
		}
	}

	minPktTsbpdTime, maxPktTsbpdTime := uint64(0), uint64(0)
	ackSequenceNumber := r.lastACKSequenceNumber

	e := r.packetList.Front()
	if e != nil {
		p := e.Value.(packet.Packet)

		minPktTsbpdTime = p.Header().PktTsbpdTime
		maxPktTsbpdTime = p.Header().PktTsbpdTime
	}

	// Find the sequence number up until we have all in a row.
	// Where the first gap is (or at the end of the list) is where we can ACK to.

	for e := r.packetList.Front(); e != nil; e = e.Next() {
		p := e.Value.(packet.Packet)

		// Skip packets that we already ACK'd.
		if p.Header().PacketSequenceNumber.Lte(ackSequenceNumber) {
			continue
		}

		// If there are packets that should have been delivered by now, move forward.
		if p.Header().PktTsbpdTime <= now {
			ackSequenceNumber = p.Header().PacketSequenceNumber
			continue
		}

		// Check if the packet is the next in the row.
		if p.Header().PacketSequenceNumber.Equals(ackSequenceNumber.Inc()) {
			ackSequenceNumber = p.Header().PacketSequenceNumber
			maxPktTsbpdTime = p.Header().PktTsbpdTime
			r.statistics.MsBuf = (maxPktTsbpdTime - minPktTsbpdTime) / 1_000
			continue
		}

		break
	}

	ok = true
	sequenceNumber = ackSequenceNumber.Inc()

	// Keep track of the last ACK's sequence number. With this we can faster ignore
	// packets that come in late that have a lower sequence number.
	r.lastACKSequenceNumber = ackSequenceNumber

	r.lastPeriodicACK = now
	r.nPackets = 0

	return
}

func (r *receiver) periodicNAK(now uint64) []circular.Number {
	r.lock.RLock()
	defer r.lock.RUnlock()

	if now-r.lastPeriodicNAK < r.periodicNAKInterval {
		return nil
	}

	list := []circular.Number{}

	// Send a periodic NAK

	ackSequenceNumber := r.lastACKSequenceNumber

	// Send a NAK for all gaps.
	// Not all gaps might get announced because the size of the NAK packet is limited.
	for e := r.packetList.Front(); e != nil; e = e.Next() {
		p := e.Value.(packet.Packet)

		// Skip packets that we already ACK'd.
		if p.Header().PacketSequenceNumber.Lte(ackSequenceNumber) {
			continue
		}

		// If this packet is not in sequence, we stop here and report that gap, minus the parts
		// still held back by the reorder tolerance (SRTO_LOSSMAXTTL).
		if !p.Header().PacketSequenceNumber.Equals(ackSequenceNumber.Inc()) {
			from, to := ackSequenceNumber.Inc(), p.Header().PacketSequenceNumber.Dec()
			if len(r.pendingLoss) == 0 {
				list = append(list, from, to)
			} else {
				start, open := from, false
				for s := from; ; s = s.Inc() {
					if r.isPendingLoss(s) {
						if open {
							list = append(list, start, s.Dec())
							open = false
						}
					} else if !open {
						start, open = s, true
					}
					if s.Equals(to) {
						break
					}
				}
				if open {
					list = append(list, start, to)
				}
			}
		}

		ackSequenceNumber = p.Header().PacketSequenceNumber
	}

	r.lastPeriodicNAK = now

	return list
}

func (r *receiver) Tick(now uint64) {
	if ok, sequenceNumber, lite := r.periodicACK(now); ok {
		r.sendACK(sequenceNumber, lite)
	}

	r.lock.Lock()
	r.expirePendingLoss(now)
	r.lock.Unlock()

	if list := r.periodicNAK(now); len(list) != 0 {
		r.sendNAK(list)
	}

	// Deliver packets whose PktTsbpdTime is ripe
	r.lock.Lock()
	lastDeliveredSequenceNumber := r.lastDeliveredSequenceNumber
	removeList := make([]*list.Element, 0, r.packetList.Len())
	for e := r.packetList.Front(); e != nil; e = e.Next() {
		p := e.Value.(packet.Packet)

		if p.Header().PacketSequenceNumber.Lte(r.lastACKSequenceNumber) && p.Header().PktTsbpdTime <= now {
			r.statistics.PktBuf--
			r.statistics.ByteBuf -= p.Len()

			r.lastDeliveredSequenceNumber = p.Header().PacketSequenceNumber

			r.deliver(p)
			removeList = append(removeList, e)
		} else {
			break
		}
	}

	if len(removeList) != 0 {
		// Remove packets from buffer and count the number of actually lost packets
		for _, e := range removeList {
			p := e.Value.(packet.Packet)

			distance := lastDeliveredSequenceNumber.Distance(p.Header().PacketSequenceNumber)
			if distance > 1 {
				r.statistics.PktLost += uint64(distance - 1)
			}

			lastDeliveredSequenceNumber = p.Header().PacketSequenceNumber

			r.packetList.Remove(e)
		}

		distance := lastDeliveredSequenceNumber.Distance(r.lastDeliveredSequenceNumber)
		if distance > 1 {
			r.statistics.PktLost += uint64(distance - 1)
		}
	}
	r.lock.Unlock()

	r.lock.Lock()
	tdiff := now - r.rate.last // microseconds

	if tdiff > r.rate.period {
		r.rate.packetsPerSecond = float64(r.rate.packets) / (float64(tdiff) / 1000 / 1000)
		r.rate.bytesPerSecond = float64(r.rate.bytes) / (float64(tdiff) / 1000 / 1000)
		if r.rate.bytes != 0 {
			r.rate.pktLossRate = float64(r.rate.bytesRetrans) / float64(r.rate.bytes) * 100
		} else {
			r.rate.bytes = 0
		}

		r.rate.packets = 0
		r.rate.bytes = 0
		r.rate.bytesRetrans = 0

		r.rate.last = now
	}
	r.lock.Unlock()
}

func (r *receiver) SetRTT(rtt uint64) {
	r.lock.Lock()
	defer r.lock.Unlock()

	r.rtt = rtt
}

func (r *receiver) SetNAKInterval(nakInterval uint64) {
	r.lock.Lock()
	defer r.lock.Unlock()

	r.periodicNAKInterval = nakInterval
}

func (r *receiver) String(t uint64) string {
	var b strings.Builder

	b.WriteString(fmt.Sprintf("maxSeen=%d lastACK=%d lastDelivered=%d\n", r.maxSeenSequenceNumber.Val(), r.lastACKSequenceNumber.Val(), r.lastDeliveredSequenceNumber.Val()))

	r.lock.RLock()
	for e := r.packetList.Front(); e != nil; e = e.Next() {
		p := e.Value.(packet.Packet)

		b.WriteString(fmt.Sprintf("   %d @ %d (in %d)\n", p.Header().PacketSequenceNumber.Val(), p.Header().PktTsbpdTime, int64(p.Header().PktTsbpdTime)-int64(t)))
	}
	r.lock.RUnlock()

	return b.String()
}
