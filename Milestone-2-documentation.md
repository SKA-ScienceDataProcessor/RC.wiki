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
