# The code is subject to Purdue University copyright policies.
# Do not share, distribute, or post online.

import time
import sys
import queue
from client import Client
from packet import Packet

class MyClient(Client):
    """Implement a reliable transport"""

    def __init__(self, addr, sendFile, recvFile, MSS):
        """Client A is sending bytes from file 'sendFile' to client B.
           Client B stores the received bytes from A in file 'recvFile'.
        """
        Client.__init__(self, addr, sendFile, recvFile, MSS)  # initialize superclass
        self.connSetup = 0
        self.connEstablished = 0
        self.connTerminate = 0
        self.sendFile = sendFile
        self.recvFile = recvFile
        """add your own class fields and initialization code here"""
        self.sendSeq = 1 # sequence numbers of sent packets
        self.upto_ACK = 0 # Highest consecutive ACK A has received
        self.unacked = {} # un-ACKed packets A has sent
        self.timer = {} # time packet was last sent
        self.RTO = 5.0 # retransmission timeout
        self.dup_ACK = 0 # number of duplicate ACKs A has received
        self.seq = 1 # seqNum of next expected packet by B
        self.unwritten = {} # packets received but unwritten to B


    def handleRecvdPackets(self):
        """Handle packets recvd from the network.
           This method is called every 0.1 seconds.
        """
        if self.link:
            packet = self.link.recv(self.addr) # receive a packet from the link
            if packet:
                # log recvd packet
                self.f.write("Packet - srcAddr: " + packet.srcAddr + " dstAddr: " + packet.dstAddr + " seqNum: " + str(packet.seqNum) + " ackNum: " + str(packet.ackNum) + " SYNFLag: " + str(packet.synFlag) + " ACKFlag: " + str(packet.ackFlag) + " FINFlag: " + str(packet.finFlag) + " Payload: " + str(packet.payload))
                self.f.write("\n")

                # handle recvd packets for client A (sender of the file)
                if self.addr == "A":
                    if packet.synFlag == 1 and packet.ackFlag == 1: # received a SYN-ACK packet
                        packet = Packet("A", "B", 1, 1, 0, 1, 0, None) # create an ACK packet
                        if self.link:
                            self.link.send(packet, self.addr) # send ACK packet out into the network
                        self.connEstablished = 1

                    elif packet.finFlag == 1 and packet.ackFlag == 1: # received a FIN-ACK packet
                        packet = Packet("A", "B", 0, 0, 0, 1, 0, None) # create an ACK packet
                        if self.link:
                            self.link.send(packet, self.addr) # send ACK packet out into the network

                    # received an ACK packet (for DATA packet)
                    elif packet.ackFlag == 1: 
                        # B received this packet, remove from unacked (no error if already removed)
                        self.unacked.pop(packet.seqNum, None)
                        self.timer.pop(packet.seqNum, None)

                        # new cumulative ACK, B has everything up to ackNum
                        if packet.ackNum > self.upto_ACK:
                            for s in range(self.upto_ACK + 1, packet.ackNum + 1): # remove all packets up to ackNum
                                self.unacked.pop(s, None)
                                self.timer.pop(s, None)
                            self.upto_ACK = packet.ackNum # update highest consecutive ACK
                            self.dup_ACK = 0 # reset duplicate counter
                            
                        # duplicate ACK, packet after upto_ACK is missing
                        else:
                            self.dup_ACK += 1 # increment duplicate counter
                            missing = self.upto_ACK + 1 # next packet B needs
                            # fast retransmit on exactly the 3rd duplicate ACK, so only once per hole
                            if self.dup_ACK == 3 and missing in self.unacked:
                                packet = Packet("A", "B", missing, 0, 0, 1, 0, self.unacked[missing].payload) # fresh copy of missing packet
                                self.unacked[missing] = packet
                                self.timer[missing] = time.time() # restart this packet's timer
                                if self.link:
                                    self.link.send(packet, self.addr) # retransmit DATA packet (timer handles it if this is lost)



                # handle recvd packets for client B (receiver of the file)
                if self.addr == "B":
                    if packet.synFlag == 1: # received a SYN packet
                        packet = Packet("B", "A", 0, 1, 1, 1, 0, None) # create a SYN-ACK packet
                        if self.link:
                            self.link.send(packet, self.addr) # send SYN-ACK packet out into the network
                        self.connSetup = 1

                    elif packet.finFlag == 1: # received a FIN packet
                        packet = Packet("B", "A", 0, 0, 0, 1, 1, None) # create a FIN-ACK packet
                        if self.link:
                            self.link.send(packet, self.addr) # send FIN-ACK packet out into the network
                        self.connTerminate = 1

                    elif self.connSetup == 1 and packet.ackFlag == 1: # received an ACK packet for SYN-ACK
                        self.connSetup = 0

                    elif self.connTerminate == 1 and packet.ackFlag == 1: # received an ACK packet for FIN-ACK
                        self.connTerminate = 0

                    # data packet
                    elif packet.ackFlag == 1 and self.connSetup == 0 and self.connTerminate == 0: 
                        # correct next expected packet
                        if packet.seqNum == self.seq: 
                            self.recvFile.write(packet.payload) # write the contents of the packet to recvFile
                            self.seq += 1; # increment seq so expecting next packet now
                            while self.seq in self.unwritten: # write queued packets
                                self.recvFile.write(self.unwritten[self.seq]) # write
                                self.unwritten.pop(self.seq) # dequeue
                                self.seq += 1 # increment next expected packet
                        # future packet
                        elif packet.seqNum > self.seq: # out of order, earlier packet dropped
                            self.unwritten[packet.seqNum] = packet.payload # add to unwritten queue
                        # else, packet.seqNum < self.seq: ACK dropped, retransmit ACK

                        # send ACK
                        acket = Packet("B", "A", packet.seqNum, self.seq - 1, 0, 1, 0)
                        self.link.send(acket, self.addr)



    def sendPackets(self):
        """Send packets into the network.
           This method is called every 0.1 seconds.
        """
        # send packets from client A (sender of the file)
        if self.addr == "A":
            if self.connSetup == 0:
                packet = Packet("A", "B", 0, 0, 1, 0, 0, None) # create a SYN packet
                if self.link:
                    self.link.send(packet, self.addr) # send SYN packet out into the network
                self.connSetup = 1

            if self.connEstablished == 1 and self.connTerminate == 0:
                # retransmit packets who reached timer limit
                now = time.time()
                for s in sorted(self.unacked):
                    if now - self.timer[s] > self.RTO:
                        packet = Packet("A", "B", s, 0, 0, 1, 0, self.unacked[s].payload) # fresh copy, don't resend the same object
                        self.unacked[s] = packet
                        self.timer[s] = now # restart this packet's timer
                        if self.link:
                            self.link.send(packet, self.addr) # retransmit DATA packet
                        return # send at most one packet per tick; retransmissions take priority

                content = self.sendFile.read(self.MSS) # read MSS bytes from sendFile
                if content:
                    packet = Packet("A", "B", self.sendSeq, 0, 0, 1, 0, content) # create a packet
                    self.unacked[self.sendSeq] = packet
                    self.timer[self.sendSeq] = time.time() # start timer for this packet
                    self.sendSeq += 1
                    if self.link:
                        self.link.send(packet, self.addr) # send DATA packet out into the network

                elif not self.unacked:
                    # start connection termination
                    packet = Packet("A", "B", 0, 0, 0, 1, 1, None) # create a FIN packet
                    if self.link:
                        self.link.send(packet, self.addr) # send FIN packet out into the network
                    self.connTerminate = 1

        # send packets from client B (receiver of the file)
        if self.addr == "B":
            pass

