# Spring Boot Chaos Monkey faults

The standard Litmus runner supports `spring-boot-app-kill`,
`spring-boot-cpu-stress`, `spring-boot-memory-stress`, `spring-boot-latency`,
`spring-boot-exceptions`, and `spring-boot-faults` through the same
[experiment entry point](experiment/spring-boot-faults.go). The target
application must have the Chaos Monkey for Spring Boot actuator enabled.
The combined `spring-boot-faults` mode enables the assault types selected by
the `CM_*_ACTIVE` environment variables.

The actuator endpoint defaults to port `8080` (`CM_PORT`) and path
`/actuator/chaosmonkey` (`CM_PATH`). See the
[environment parser](../../../pkg/spring-boot/spring-boot-chaos/environment/environment.go)
for the full set of settings and defaults.

<table>
<tr>
<th> Name </th>
<th> Description </th>
<th> Configuration </th>
</tr>
<tr>
 <td> Spring Boot App Kill </td>
 <td> This experiment allows injecting Chaos Monkey app-kill assaults on Spring Boot applications, which have the [Chaos Monkey for Spring Boot](https://codecentric.github.io/chaos-monkey-spring-boot/) in their classpath. It can target random pods with a Spring Boot application and allows configuring the assaults to inject app-kill. It tests the resiliency of the system when some applications are having unexpected faulty behavior.</td>
 <td> See the environment parser above. </td>
 </tr>
<tr>
 <td> Spring Boot CPU Stress </td>
 <td> This experiment allows injecting Chaos Monkey cpu-stress assaults on Spring Boot applications, which have the [Chaos Monkey for Spring Boot](https://codecentric.github.io/chaos-monkey-spring-boot/) in their classpath. It can target random pods with a Spring Boot application and allows configuring the assaults to inject cpu-stress. It tests the resiliency of the system when some applications are having unexpected faulty behavior.</td>
 <td> See the environment parser above. </td>
 </tr>
<tr>
 <td> Spring Boot Memory Stress </td>
 <td> This experiment allows injecting Chaos Monkey memory-stress assaults on Spring Boot applications, which have the [Chaos Monkey for Spring Boot](https://codecentric.github.io/chaos-monkey-spring-boot/) in their classpath. It can target random pods with a Spring Boot application and allows configuring the assaults to inject memory-stress. It tests the resiliency of the system when some applications are having unexpected faulty behavior.</td>
 <td> See the environment parser above. </td>
 </tr>
<tr>
 <td> Spring Boot Latency </td>
 <td> This experiment activates Chaos Monkey latency assaults in the target Spring Boot application, adding delay to application requests. </td>
 <td> See the environment parser above. </td>
 </tr>
<tr>
 <td> Spring Boot Exceptions </td>
 <td> This experiment allows injecting Chaos Monkey exceptions assaults on Spring Boot applications, which have the [Chaos Monkey for Spring Boot](https://codecentric.github.io/chaos-monkey-spring-boot/) in their classpath. It can target random pods with a Spring Boot application and allows configuring the assaults to inject exceptions. It tests the resiliency of the system when some applications are having unexpected faulty behavior.</td>
 <td> See the environment parser above. </td>
 </tr>
<tr>
 <td> Spring Boot Faults </td>
 <td> This experiment allows injecting Chaos Monkey faults assaults on Spring Boot applications, which have the [Chaos Monkey for Spring Boot](https://codecentric.github.io/chaos-monkey-spring-boot/) in their classpath. It can target random pods with a Spring Boot application and allows configuring the assaults to inject spring-boot faults. It tests the resiliency of the system when some applications are having unexpected faulty behavior.</td>
 <td> See the environment parser above. </td>
 </tr>
 </table>

