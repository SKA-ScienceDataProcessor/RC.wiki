## Glossary

We glossary because we need to clearly define meaning of terminology. Same words
have different (or worse subtly different) meaning.

 * *CH* - cloud haskell

 * *Node* - In context of clusters it's single computer in cluster. In context of
   CH it's single instance of distributed program (OS process). I.e. single
   cluster node may execute several CH nodes.

 * *OS process* - operating system process
 
 * *CH process* - single process of CH. It's implemented as green thread
   in GHC runtime.


## Overview

Documentation is structure as follows. In the first part we cover user API

In second we detail how 



## Actor

Main building blocks of DNA program are actors and groups of
actors. Actors are executed concurrently and usually on different
cluster nodes. (Although not necessary, see `eval`). We have two types
of actors (it's possible that we'll have to add more in the future)

  1. Normal actors. It's computation which takes single input parameter and
     produces single result.

  2. Collector actor. It takes set of results from group of processes (out of
     order!) and produces single output value.

All actors own node on which it runs and set of nodes. They can spawn actors on
local node and on any node it owns. 

  FIXME: elaborate ownership semantics

Connections between actors are specified during actor's creation.

  FIXME: elaborate connection semantics

All communicaions between actors are limited to:

 * Receiving input parameter (parameters for collect actor) from parent
   actor/other actor

 * Receiving result from child processes

 * Sending result 


When we can distribute
Note that single actors are have rank 0 in group of size 1. 

  FIXME: error types and their handling.

  FIXME: structure of actors


### Spawning of actors

For spawning actor/group of actors we need to allocate resources for them first.

If we don't have enough resources allocation will fail.


### Connecting actors

We have quite a few number of primitives for connecting actors



### Fault tolerance

Failures in distributed computations are frequent enough that we have to handle
them in meaningful manner.

Generally we cannot do anything meaningful when actors fails and simply
propagate error to actor which depend on result of failed actor.

In some cases we could ignore few failures if we divide computation in large
enough number of chunks. This is failout strategy. 


Lastly we could in principle implement restart of 


Another useful option is restarting failed computation. 






## Internal implementation

Every


Actors are arranged in tree structure and 









## API

API could be divided in two major parts. One for DNA users and one for DNA
implementors. First aims to be as simple as possible and abstract over
implementation details. For example we try hard to not expose in API that DNA is
implemented using CH.

DNA is build around actors. Each actor receives single input parameter when it
starts, it may spawn other actors and finally actor produces single result which
is send to other actor.


!!!
Execution of actors

!!!
Error propagation

!!!
Scheduling


### Basic data types

#### `DNA` monad

All DNA programs are constructed in the DNA monad which provides
imperative looking API and encapsulates spawning of actors, scheduling and
monitoring for failures.



#### `Actor a b` data type

 * `a` - type of input for actor
 * `b` - type of value produced by actor.

Actors in DNA are very similar to the effectful functions which could
be executed remotely and it time is roughly `a → DNA b`. Because of CH
limitation we have to wrap such function into Actor wrapper.

Note that `Actor` describes what actor do and to perform some action
we must spawn actor and connect its input and output to some other
actor.


#### `Shell a b`

Shell actor is actor which is already running but its inputs and
outputs are not connected yet.


#### Forking actors

#### Building dataflow graph

#### Delayed values

#### Failure handling
