package org.hypertrace.notification.config.service;

import com.typesafe.config.Config;
import io.grpc.Channel;
import io.grpc.Status;
import io.grpc.stub.StreamObserver;
import java.util.List;
import java.util.UUID;
import java.util.stream.Collectors;
import lombok.extern.slf4j.Slf4j;
import org.hypertrace.config.service.change.event.api.ConfigChangeEventGenerator;
import org.hypertrace.core.grpcutils.context.RequestContext;
import org.hypertrace.notification.config.service.v1.CreateNotificationChannelRequest;
import org.hypertrace.notification.config.service.v1.CreateNotificationChannelResponse;
import org.hypertrace.notification.config.service.v1.DeleteNotificationChannelRequest;
import org.hypertrace.notification.config.service.v1.DeleteNotificationChannelResponse;
import org.hypertrace.notification.config.service.v1.GetAllNotificationChannelsRequest;
import org.hypertrace.notification.config.service.v1.GetAllNotificationChannelsResponse;
import org.hypertrace.notification.config.service.v1.GetNotificationChannelRequest;
import org.hypertrace.notification.config.service.v1.GetNotificationChannelResponse;
import org.hypertrace.notification.config.service.v1.NotificationChannel;
import org.hypertrace.notification.config.service.v1.NotificationChannelConfigServiceGrpc;
import org.hypertrace.notification.config.service.v1.NotificationChannelDetails;
import org.hypertrace.notification.config.service.v1.UpdateNotificationChannelRequest;
import org.hypertrace.notification.config.service.v1.UpdateNotificationChannelResponse;

@Slf4j
public class NotificationChannelConfigServiceImpl
    extends NotificationChannelConfigServiceGrpc.NotificationChannelConfigServiceImplBase {

  static final String NOTIFICATION_CHANNEL_CONFIG_SERVICE_CONFIG =
      "notification.channel.config.service";

  private final NotificationChannelStore notificationChannelStore;
  private final NotificationChannelConfigServiceRequestValidator validator;
  private Config notificationChannelConfig = null;

  public NotificationChannelConfigServiceImpl(
      Channel channel, Config config, ConfigChangeEventGenerator configChangeEventGenerator) {
    if (config.hasPath(NOTIFICATION_CHANNEL_CONFIG_SERVICE_CONFIG)) {
      this.notificationChannelConfig = config.getConfig(NOTIFICATION_CHANNEL_CONFIG_SERVICE_CONFIG);
    }
    this.notificationChannelStore =
        new NotificationChannelStore(channel, configChangeEventGenerator);
    this.validator = new NotificationChannelConfigServiceRequestValidator();
  }

  @Override
  public void createNotificationChannel(
      CreateNotificationChannelRequest request,
      StreamObserver<CreateNotificationChannelResponse> responseObserver) {
    try {
      RequestContext requestContext = RequestContext.CURRENT.get();
      List<NotificationChannel> existingNotificationChannels =
          notificationChannelStore.getAllConfigData(requestContext);
      validator.validateCreateNotificationChannelRequest(
          requestContext, request, notificationChannelConfig, existingNotificationChannels);
      NotificationChannel.Builder builder =
          NotificationChannel.newBuilder()
              .setId(UUID.randomUUID().toString())
              .setNotificationChannelMutableData(request.getNotificationChannelMutableData());
      NotificationChannelDetails details =
          NotificationChannelStore.buildChannelDetails(
              notificationChannelStore.upsertObject(requestContext, builder.build()));
      responseObserver.onNext(
          CreateNotificationChannelResponse.newBuilder()
              .setNotificationChannel(details.getNotificationChannel())
              .setNotificationChannelDetails(details)
              .build());
      responseObserver.onCompleted();
    } catch (Exception e) {
      log.error("Create Notification Channel RPC failed for request:{}", request, e);
      responseObserver.onError(e);
    }
  }

  @Override
  public void updateNotificationChannel(
      UpdateNotificationChannelRequest request,
      StreamObserver<UpdateNotificationChannelResponse> responseObserver) {
    try {
      RequestContext requestContext = RequestContext.CURRENT.get();
      List<NotificationChannel> existingNotificationChannels =
          notificationChannelStore.getAllConfigData(requestContext);
      validator.validateUpdateNotificationChannelRequest(
          requestContext, request, notificationChannelConfig, existingNotificationChannels);
      NotificationChannelDetails details =
          NotificationChannelStore.buildChannelDetails(
              notificationChannelStore.upsertObject(
                  requestContext,
                  NotificationChannel.newBuilder()
                      .setId(request.getId())
                      .setNotificationChannelMutableData(
                          request.getNotificationChannelMutableData())
                      .build()));
      responseObserver.onNext(
          UpdateNotificationChannelResponse.newBuilder()
              .setNotificationChannel(details.getNotificationChannel())
              .setNotificationChannelDetails(details)
              .build());
      responseObserver.onCompleted();
    } catch (Exception e) {
      log.error("Update Notification Channel RPC failed for request:{}", request, e);
      responseObserver.onError(e);
    }
  }

  @Override
  public void getAllNotificationChannels(
      GetAllNotificationChannelsRequest request,
      StreamObserver<GetAllNotificationChannelsResponse> responseObserver) {
    try {
      RequestContext requestContext = RequestContext.CURRENT.get();
      validator.validateGetAllNotificationChannelsRequest(requestContext, request);
      List<NotificationChannelDetails> notificationChannelDetails =
          notificationChannelStore.getAllChannelDetails(requestContext);
      // The flat channel list is retained for clients that predate the details field.
      List<NotificationChannel> notificationChannels =
          notificationChannelDetails.stream()
              .map(NotificationChannelDetails::getNotificationChannel)
              .collect(Collectors.toUnmodifiableList());
      GetAllNotificationChannelsResponse getAllNotificationChannelsResponse =
          GetAllNotificationChannelsResponse.newBuilder()
              .addAllNotificationChannels(notificationChannels)
              .addAllNotificationChannelDetails(notificationChannelDetails)
              .build();
      responseObserver.onNext(getAllNotificationChannelsResponse);
      responseObserver.onCompleted();
    } catch (Exception e) {
      log.error("Get All Notification Channels RPC failed for request:{}", request, e);
      responseObserver.onError(e);
    }
  }

  @Override
  public void deleteNotificationChannel(
      DeleteNotificationChannelRequest request,
      StreamObserver<DeleteNotificationChannelResponse> responseObserver) {
    try {
      RequestContext requestContext = RequestContext.CURRENT.get();
      validator.validateDeleteNotificationChannelRequest(requestContext, request);
      notificationChannelStore
          .deleteObject(requestContext, request.getNotificationChannelId())
          .orElseThrow(Status.NOT_FOUND::asRuntimeException);
      responseObserver.onNext(DeleteNotificationChannelResponse.getDefaultInstance());
      responseObserver.onCompleted();
    } catch (Exception e) {
      log.error("Delete Notification Channel RPC failed for request:{}", request, e);
      responseObserver.onError(e);
    }
  }

  @Override
  public void getNotificationChannel(
      GetNotificationChannelRequest request,
      StreamObserver<GetNotificationChannelResponse> responseObserver) {
    try {
      RequestContext requestContext = RequestContext.CURRENT.get();
      validator.validateGetNotificationChannelRequest(requestContext, request);
      NotificationChannelDetails details =
          notificationChannelStore
              .getChannelDetails(requestContext, request.getNotificationChannelId())
              .orElseThrow(Status.NOT_FOUND::asRuntimeException);
      responseObserver.onNext(
          GetNotificationChannelResponse.newBuilder()
              .setNotificationChannel(details.getNotificationChannel())
              .setNotificationChannelDetails(details)
              .build());
      responseObserver.onCompleted();
    } catch (Exception e) {
      log.error("Get Notification Channel by id RPC failed for request:{}", request, e);
      responseObserver.onError(e);
    }
  }
}
