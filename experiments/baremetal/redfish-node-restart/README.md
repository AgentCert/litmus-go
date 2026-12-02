## Experiment Metadata

<table>
<tr>
<th> Name </th>
<th> Description </th>
<th> Watch Progress </th>
<th> Documentation Link </th>
</tr>
<tr>
 <td> Redfish node restart </td>
 <td> This experiment causes node restart of baremetal nodes using the provided IPMI IP and credentials via redfish
 API. It can help test study the behaviour of kubernetes cluster during the node failure.</td>
 <td> Monitor the node with <code>ping &lt;node-ip&gt;</code> or <code>kubectl get nodes -w</code>. </td>
 <td> <a href="../../../pkg/baremetal/redfish-node-restart/environment/environment.go">Environment variables</a> </td>
 </tr>
 </table>
