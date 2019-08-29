## 关于基于流协议的处理
### 关于Socket缓冲区的一个小警告
在类似TCP/Ip的基于流的传输协议中，接收到的数据是被存储在一个socket接收缓冲区中的（socket erceive buffer），而且不幸的是，这个基于流协议的缓冲区不是基于数据包的队列（packets Queue），而是一个基于字节的队列（bytes Queue）。
这意味着尽管你发送了2个独立的数据包的2条消息，对操作系统而言，它并不会当做2条独立消息对待，在它来看仅仅是一连串的字节而已。因此，这里并不保证你读取的数据正好是对端发送的那些数据。

举个栗子，让我们假设操作系统的TCP/Ip协议栈已经接收了下面3个数据包：
````
+-----------------+
| ABC | DEF | GHI |
+-----------------+
````
因为基于流协议的常规特性，应用程序很大可能会以下面的分段进行读取。
````
+--------------------+
| AB | CDEF | G | HI |
+--------------------+
````
因此，一个接收端，不管是服务端还是客户端，都应该整理这些接收到的数据到1个或多个有意义的数据帧，这些数据帧能够被应用逻辑更方便的读懂，基于上面的栗子，接收到的数据应该被这样构建:
````
+-----------------+
| ABC | DEF | GHI |
+-----------------+
````

#### 解决方案1
回到刚刚的Time客户端的栗子，这里我们有一个相同的问题。
一个32-bit的整形是一个非常小的数据量，它经常看上去不会被分段。但是问题的关键是它是存在被分段的可能性，而且这样的可能性会随着流量的上升而上升的。

最简单的解决办法就是创建一个内部缓冲buffer，然后一直等到4个字节全部都接收到该缓存中。
下面我们来修改 **TimeClientHandler **的实现去修正这个问题：

````
package io.netty.example.time;

import java.util.Date;

public class TimeClientHandler extends ChannelHandlerAdapter {
    private ByteBuf buf;
    
    @Override
    public void handlerAdded(ChannelHandlerContext ctx) {
        buf = ctx.alloc().buffer(4); // (1)
    }
    
    @Override
    public void handlerRemoved(ChannelHandlerContext ctx) {
        buf.release(); // (1)
        buf = null;
    }
    
    @Override
    public void channelRead(ChannelHandlerContext ctx, Object msg) {
        ByteBuf m = (ByteBuf) msg;
        buf.writeBytes(m); // (2)
        m.release();
        
        if (buf.readableBytes() >= 4) { // (3)
            long currentTimeMillis = (buf.readUnsignedInt() - 2208988800L) * 1000L;
            System.out.println(new Date(currentTimeMillis));
            ctx.close();
        }
    }
    
    @Override
    public void exceptionCaught(ChannelHandlerContext ctx, Throwable cause) {
        cause.printStackTrace();
        ctx.close();
    }
}
````
<li> 1. 一个 ChannelHandler 有2个生命周期的监听方法：handlerAdded()和handlerRemoved()。可以去做一些任意的初始化工作，只要尽量不要阻塞太长的时间。
<li> 2. 将接收到的数据累计到buf。
<li> 3. 然后，必须校验是否buf已经有足够的数据（这里是4个字节），如果足够才能执行业务逻辑。否则，netty会在接收到更多的数据以后，继续调用 channelRead()方法，直到4个字节全部被累计。

#### 解决方案2
尽管第1种方案已经解决了Time客户端的问题，但是被修改过的Handler看上去不那么干净了。
设想一个更复杂的协议，例如：包含了多个字段、或是一个可变长的字段，这ChannelHandler的实现就马上变得不可维护。

正如你可能已经注意到的那样，你可以添加更多的 ChannelHandler 到一个 ChannelPipeline 中，因此，你可以分离一个简单的ChannelHandler到多个模块中去维护，来降低应用程序的复杂性。例如，你可以将TimeClientHandler分离为2个Handler：
<li> TimeDecoder 专门处理分段的问题 。
<li> TimeClinetHandler 最开始的那个简单的初始化版本。
很幸运，Netty提供了一个可扩展的类来帮助你写出第一个开箱即用的程序TimeDecoder
````
package io.netty.example.time;

public class TimeDecoder extends ByteToMessageDecoder { // (1)
    @Override
    protected void decode(ChannelHandlerContext ctx, ByteBuf in, List<Object> out) { // (2)
        if (in.readableBytes() < 4) {
            return; // (3)
        }
        
        out.add(in.readBytes(4)); // (4)
    }
}
````
<li> 1. ByteToMessageDecoder 是ChannelHandler的实现类，它使得数据拆分变得容易；
<li> 2. 一旦接收到新数据，ByteToMessageDecoder 就会调用 decode() 方法，并携带内部维护的一个累积的缓存。
<li> 3. decode()方法可以决定向out中添加任何对象，这里累积缓冲没有足够的数据，ByteToMessageDecoder 会在有更多数据被接收以后再次调用decode()。
<li> 4. 如果decode()方法加入了一个对象到out中，代表该解码器解码一条消息成功。ByteToMessageDecoder 将丢弃累积缓冲中的已读部分。请记住你不需要解码多个消息，ByteToMessageDecoder会一直调用decode()方法直到没有东西可以添加到out.



