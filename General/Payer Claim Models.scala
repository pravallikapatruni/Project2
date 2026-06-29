// Databricks notebook source
package com.optum.impactintelligence.payerclaim.models

/******************************* Case Classes for defining schemas for Int_Claim_Member ******************************/
case class MemberInsurance(insurerId:String=null,insurerName:String=null)

case class MemberDetails(memberId: String = null,  memberIdSourceSystem:String=null,membersSubscriber: Seq[MembersSubscriber] = null, memberAltIds: Seq[MemberAltIds] = null, memberNameAndDemographic: Seq[MemberNameAndDemographic] = null, memberAddress: Seq[MemberAddress] = null, memberSupplemental: Seq[MemberSupplemental] = null, memberPrimaryCareProvider: Seq[MemberPrimaryCareProvider] = null, memberEmployerGroup: Seq[MemberEmployerGroup] = null, memberHealthplanEnrollment: Seq[MemberHealthplanEnrollment] = null,memberCob:Seq[MemberCob]=null)

case class MembersSubscriber(membersSubscriberRecordSequenceNumber:java.lang.Integer=null,membersSubscriberRecordEffectiveDate:String=null,membersSubscriberRecordExpirationDate:String=null,memberSubscriberId:String=null,memberMasterIdSubscriber:String=null,memberRelationshipToSubscriberCode:String=null,memberRelationshipToSubscriberClientDefinedValueDescription:String=null)

case class MemberAltIds(memberAltIdsRecordSequenceNumber:java.lang.Integer=null,memberAltIdsRecordEffectiveDate:String=null,memberAltIdsRecordExpirationDate:String=null,memberMasterId:String=null,memberHicn:String=null,memberMbi:String=null,memberMcaidId:String=null,memberCcardId:String=null,memberDcardId:String=null,memberRcardId:String=null,memberUcardId:String=null,memberDeidentifiedId:String=null,memberCmcal:String=null,memberAltIdsClientFields:String=null)

case class MemberNameAndDemographic(memberNameRecordSequenceNumber:java.lang.Integer=null,memberNameRecordEffectiveDate:String=null,memberNameRecordExpirationDate:String=null,memberFirstName:String=null,memberMiddleName:String=null,memberLastName:String=null,memberLastNameSuffix:String=null,memberGender:String=null,memberDateOfBirth:String=null,memberDateOfDeath:String=null)

case class MemberSupplementalClientFields(memberSupplementalClientFieldsLabel: String = null, memberSupplementalClientFieldsValue: String = null)

case class MemberSupplemental(memberSupplementalRecordSequenceNumber:java.lang.Integer=null,memberSupplementalRecordEffectiveDate:String=null,memberSupplementalRecordExpirationDate:String=null,memberMaritalStatus:String=null,memberStudentStatus:String=null,memberTobaccoSubstanceStatusCode:String=null,memberFederalPovertyLevelRatio:String=null,memberRaceOrEthnicity:String=null,memberRaceOrEthnicityDataSource:String=null,memberEthnicity:String=null,memberEthnicityDataSource:String=null,memberLanguage:String=null,memberSpokenLanguage:String=null,memberSpokenLanguageDataSource:String=null,memberWrittenLanguage:String=null,memberWrittenLanguageDataSource:String=null,memberOtherLanguage:String=null,memberOtherLanguageDataSource:String=null,memberSupplementalClientFields:Seq[MemberSupplementalClientFields]=null)

case class MemberAddress(memberAddressRecordSequenceNumber:java.lang.Integer=null,memberAddressRecordEffectiveDate:String=null,memberAddressRecordExpirationDate:String=null,memberStreetAddress1:String=null,memberStreetAddress2:String=null,memberCity:String=null,memberState:String=null,memberZip:String=null,memberCountry:String=null,memberPhoneNumber:String=null,memberEmail:String=null,memberAddressGeospatialLatitude:String=null,memberAddressGeospatialLongitude:String=null,memberDoNotMailIndicator:String=null,memberDoNotCallIndicator:String=null)

case class MemberPrimaryCareProvider(memberPcpRecordSequenceNumber:java.lang.Integer=null,memberPcpRecordEffectiveDate:String=null,memberPcpRecordExpirationDate:String=null,memberPrimaryCareProviderId:String=null,memberPrimaryCareProviderGroupId:String=null,memberPrimaryCareProviderAcoSharedRiskStatusLevel1Code:String=null,memberPrimaryCareProviderAcoSharedRiskStatusLevel1Description:String=null,memberPrimaryCareProviderAcoSharedRiskStatusLevel2Code:String=null,memberPrimaryCareProviderAcoSharedRiskStatusLevel2Description:String=null,memberPrimaryCareProviderAcoSharedRiskStatusLevel3Code:String=null,memberPrimaryCareProviderAcoSharedRiskStatusLevel3Description:String=null,memberPrimaryCareProviderAssignmentStartDate:String=null,memberPrimaryCareProviderAssignmentEndDate:String=null,memberPrimaryCareProviderClientFields: Seq[MemberPrimaryCareProviderClientFields] = null)

case class MemberPrimaryCareProviderClientFields(memberPrimaryCareProviderClientFieldsLabel: String = null, memberPrimaryCareProviderClientFieldsValue: String = null)

case class MemberEmployerGroup(memberEmployerGroupRecordSequenceNumber:java.lang.Integer=null,memberEmployerGroupRecordEffectiveDate:String=null,memberEmployerGroupRecordExpirationDate:String=null,memberEmployerMasterGroupId:String=null,memberEmployerMasterGroupName:String=null,memberEmployerGroupId:String=null,memberEmployerGroupName:String=null,`memberEmployerSub-GroupId`:String=null,`memberEmployerSub-GroupName`:String=null,memberEmployerId:String=null,memberEmployerName:String=null,memberEmployerTaxIdNumber:String=null,memberEmployerIndustryClassificationId:String=null,memberEmployerSize:String=null,memberEmployerContactPhoneNumber:String=null,memberEmploymentStatusIndicator:String=null,`memberEmployerGroupType/BusinessSegmentLevel1Code`:String=null,`memberEmployerGroupType/BusinessSegmentLevel1Description`:String=null,`memberEmployerGroupType/BusinessSegmentLevel2Code`:String=null,`memberEmployerGroupType/BusinessSegmentLevel2Description`:String=null,`memberEmployerGroupType/BusinessSegmentLevel3Code`:String=null,`memberEmployerGroupType/BusinessSegmentLevel3Description`:String=null,memberEmploymentStatusEffectiveDate:String=null,memberEmploymentStatusExpirationDate:String=null)

case class HealthplanEnrollmentClientFields(healthplanEnrollmentClientFieldsSequenceNumber: java.lang.Integer = null, healthplanEnrollmentClientFieldsValue: String = null,healthplanEnrollmentClientFieldsLabel:String=null,healthplanEnrollmentClientFieldsValueDescription:String=null)

case class MemberHealthplanEnrollment(memberHealthplanEnrollmentRecordSequenceNumber:java.lang.Integer=null,memberHealthplanEnrollmentRecordEffectiveDate:String=null,memberHealthplanEnrollmentRecordExpirationDate:String=null,healthplanInsurerId:String=null,healthplanInsurerPaymentSequence:String=null,healthplanContractId:String=null,healthplanSubplanId:String=null,healthplanAcaHiosPlanId:String=null,healthplanLob:String=null,healthplanEnrollmentDate:String=null,healthplanTerminationDate:String=null,`enrollment-MemberIsEmployeeOfHealthplanIndicator`:String=null,`enrollment-MemberHraIndicator`:String=null,`enrollment-MemberHsaIndicator`:String=null,`enrollment-AcaActivityIndicator`:String=null,`enrollment-MemberMcoId`:String=null,premiumMemberRate:String=null,premiumMemberRatingArea:String=null,premiumMemberPolicyRerateMonth:String=null,premiumCostShareReductionCode:String=null,rqMemberCareManagementStatus:String=null,rqEcdsDataAvailableForMember:String=null, healthplanEnrollmentClientFields: Seq[HealthplanEnrollmentClientFields] = null)

case class MemberCob(memberCobRecordSequenceNumber:java.lang.Integer=null,memberCobRecordEffectiveDate:String=null,memberCobRecordExpirationDate:String=null,memberSsn:String=null,otherInsurerMemberId:String=null,otherInsurerId:String=null,otherInsurerTin:String=null,otherInsurerName:String=null,otherInsurerPaymentSequence:String=null,otherHealthplanType:String=null,otherHealthplanMedicareTypeCode:String=null,otherHealthplanMedicareEligibilityCode:String=null,otherHealthplanCoverageElection:String=null,otherHealthplanRegion:String=null,otherHealthplanState:String=null,otherHealthplanPolicyNumber:String=null,otherHealthplanPolicyName:String=null,otherHealthplanStartDate:String=null,otherHealthplanEndDate:String=null,otherHealthplanVerificationDate:String=null,memberCobraQualifyingCode:String=null,memberCobraCoverageEffectiveDate:String=null,memberCobraCoverageExpirationDate:String=null,memberCobClientFields:Seq[MemberCobClientFields]=null)

case class MemberCobClientFields(memberCobClientFieldsSequenceNumber:java.lang.Integer=null,memberCobClientFieldsLabel:String=null,memberCobClientFieldsValue:String=null,memberCobClientFieldsValueDescription:String=null)

case class MemberRecord(insurer:MemberInsurance=null,member: MemberDetails = null)

/*********************************************************************************************************************/

/******************************* Case Classes for defining schemas for Int_Claim_Provider ****************************/

case class ProvInsurer(insurerId: String = null, insurerName: String = null)

case class ProviderAltIdsClientFields(providerAltIdsClientFieldsSequenceNumber: java.lang.Integer = null, providerAltIdsClientFieldsLabel: String = null, providerAltIdsClientFieldsValue: String = null, providerAltIdsClientFieldsValueDescription: String = null)

case class ProviderAltIds(providerEpimId:String=null,providerAltIdsRecordSequenceNumber: String = null, providerAltIdsRecordEffectiveDate: String = null, providerAltIdsRecordExpirationDate: String = null, providerMedicareId: String = null, providerMedicaidId: String = null,
                          providerCliaNumber: String = null, providerDeaNumber: String = null, providerPtan: String = null, providerUpin: String = null, providerCmsHospitalId: String = null, providerAltIdsClientFields: Seq[ProviderAltIdsClientFields] = null)

case class ProviderName(providerNameRecordSequenceNumber: java.lang.Integer = null, providerNameRecordEffectiveDate: String = null, providerNameRecordExpirationDate: String = null, providerFirstName: String = null, providerMiddleName: String = null, providerLastOrOrganizationName: String = null, providerLastNameSuffix: String = null, providerNameCredentials: String = null)

case class ProviderDemographicClientFields(providerDemographicClientFieldsSequenceNumber: java.lang.Integer = null, providerDemographicClientFieldsLabel: String = null, providerDemographicClientFieldsValue: String = null, providerDemographicClientFieldsValueDescription: String = null)

case class ProviderDemographic(providerDemographicRecordSequenceNumber: java.lang.Integer = null, providerDemographicRecordEffectiveDate: String = null, providerDemographicRecordExpirationDate: String = null, providerDateOfBirth: String = null, providerDateOfDeath: String = null,
                               providerGender: String = null, providerCapitationContractIndicator: String = null, providerParticipatesInOptumChartReviewProcess: String = null, providerDemographicClientFields: Seq[ProviderDemographicClientFields] = null)

case class ProviderMailingAddress(providerMailingAddressRecordSequenceNumber: java.lang.Integer = null, providerMailingAddressRecordEffectiveDate: String = null, providerMailingAddressRecordExpirationDate: String = null, providerMailingStreetAddress1: String = null,
                                  providerMailingStreetAddress2: String = null, providerMailingStreetAddress3: String = null, providerMailingCity: String = null, providerMailingState: String = null, providerMailingZipCode: String = null, providerMailingCountry: String = null,
                                  providerMailingPhone: String = null, providerMailingFax: String = null, providerMailingEmail: String = null)

case class ProviderPracticeAddress(providerPracticeAddressRecordSequenceNumber: java.lang.Integer = null, providerPracticeAddressRecordEffectiveDate: String = null, providerPracticeAddressRecordExpirationDate: String = null, providerPracticeOrganizationName: String = null,
                                   providerPracticeStreetAddress1: String = null, providerPracticeStreetAddress2: String = null, providerPracticeStreetAddress3: String = null, providerPracticeCity: String = null, providerPracticeState: String = null, providerPracticeZipCode: String = null,
                                   providerPracticeCountry: String = null, providerPracticePhone: String = null, providerPracticeFax: String = null, providerPracticeEmail: String = null, providerPracticeGeospatialLatitude: String = null, providerPracticeGeospatialLongitude: String = null)

case class ProviderTaxonomy(providerTaxonomyRecordSequenceNumber: java.lang.Integer = null, providerTaxonomyRecordEffectiveDate: String = null, providerTaxonomyRecordExpirationDate: String = null, providerNuccTaxonomyCode: String = null)

case class ProviderSpecialty(providerSpecialtyRecordSequenceNumber: java.lang.Integer = null, providerSpecialtyRecordEffectiveDate: String = null, providerSpecialtyRecordExpirationDate: String = null, providerSpecialityCode: String = null, providerSpecialityCodeDescription: String = null)

case class ProviderCredentials(providerCredentialsRecordSequenceNumber: java.lang.Integer = null, providerCredentialsRecordEffectiveDate: String = null, providerCredentialsRecordExpirationDate: String = null, providerStateOfLicense: String = null, providerStateLicenseNumber: String = null)

case class ProviderAssociatedGroupClientFields(providerAssociatedGroupClientFieldsSequenceNumber: java.lang.Integer = null, providerAssociatedGroupClientFieldsLabel: String = null, providerAssociatedGroupClientFieldsValue: String = null, providerAssociatedGroupClientFieldsValueDescription: String = null)

case class ProviderAssociatedGroup(providerAssociatedGroupRecordSequenceNumber: java.lang.Integer = null, providerAssociatedGroupRecordEffectiveDate: String = null, providerAssociatedGroupRecordExpirationDate: String = null, providerAssociatedGroupClientId: String = null,
                                   providerAssociatedGroupClientIdSourceSystem: String = null, providerAssociatedGroupTin: String = null, providerAssociatedGroupName: String = null, providerAssociatedGroupActiveStatus: String = null, providerAssociatedGroupIsPrimaryIndicator: String = null,
                                   providerAssociatedGroupPcpIndicator: String = null, providerAssociatedGroupAffiliationBeginDate: String = null, providerAssociatedGroupAffiliationEndDate: String = null, providerAssociatedGroupClientFields: Seq[ProviderAssociatedGroupClientFields] = null)

case class ProviderParticipationClientFields(providerParticipationClientFieldsSequenceNumber: java.lang.Integer = null, providerParticipationClientFieldsLabel: String = null, providerParticipationClientFieldsValue: String = null, providerParticipationClientFieldsValueDescription: String = null)

case class ProviderParticipation(providerParticipationRecordSequenceNumber: java.lang.Integer = null, providerParticipationRecordEffectiveDate: String = null, providerParticipationRecordExpirationDate: String = null, providerParticipationWithInsurerIndicator: String = null,
                                 providerParticipationWithInsurerDateActive: String = null, providerParticipationWithInsurerDateInactive: String = null, providerParticipationClientFields: Seq[ProviderParticipationClientFields] = null)

case class Provider(providerClientId: String = null, providerClientIdSourceSystem: String = null, providerEntityType: String = null, providerRoleCode: String = null, providerRoleCodeDescription: String = null, providerRoleAtypicalFlag: String = null, providerNpi: String = null, providerTin: String = null
                    , providerAltIds: Seq[ProviderAltIds] = null, providerName: Seq[ProviderName] = null, providerDemographic: Seq[ProviderDemographic] = null, providerMailingAddress: ProviderMailingAddress = null, providerPracticeAddress: ProviderPracticeAddress = null, providerTaxonomy: Seq[ProviderTaxonomy] = null
                    , providerSpecialty: Seq[ProviderSpecialty] = null, providerCredentials: Seq[ProviderCredentials] = null, providerAssociatedGroup: Seq[ProviderAssociatedGroup] = null, providerParticipation: Seq[ProviderParticipation] = null
                   )

case class ProviderRecord(insurer: ProvInsurer = null, provider: Provider = null)

/*********************************************************************************************************************/

/******************************* Case Classes for defining schemas for Int_Claim_Medical *****************************/

case class Payer(payerId: String = null, payerName: String = null, payerRegionCode: String = null, payerCobPaymentSequenceOrder: String = null, payerCompanyCode: String = null, payerBusinessUnitCode: String = null)

case class PayerClaimAdjudication(payerAdjudicationPlatformId: String = null, payerClaimId: String = null, payerClaimVersion: String = null, payerClaimSequenceType: String = null, payerClaimSequenceNumber: String = null,
                                  payerPriorClaimId: String = null, payerOriginalClaimId: String = null, payerClaimReceiptDate: String = null, payerClaimAdjudicationStatusCode: String = null,
                                  payerClaimAdjudicationReasonCode: String = null, payerClaimAdjudicationDate: String = null, payerClaimPostDate: String = null, payerClaimPaidDate: String = null,
                                  payerClaimPricingMethodology: String = null, payerClaimEncounterOrCapitationIndicator: String = null, payerClaimCheckOrEftTraceNumber: String = null, payerClaimPaymentCode: String = null,
                                  payerClaimBcbsItsClaimIndicator: String = null, payerClaimBcbsItsSccfNumber: String = null, payerClaimMedicalRecordIndicator: String = null, payerClaimMedicalRecordNumber: String = null)

case class PayerClaimImplementation(payerClaimBypassIndicator: String = null, payerClaimBypassReasonCode: String = null)

case class PayerClaimAdjustmentCarcCodes(payerClaimAdjustmentRecordSequenceNumber: java.lang.Integer = null, payerClaimAdjustmentGroupCode: String = null, payerClaimAdjustment1Reason: String = null,
                                         payerClaimAdjustment1Quantity: java.lang.Integer = null, payerClaimAdjustment1Amount: String = null, payerClaimAdjustment2Reason: String = null, payerClaimAdjustment2Quantity: java.lang.Integer = null,
                                         payerClaimAdjustment2Amount: String = null, payerClaimAdjustment3Reason: String = null, payerClaimAdjustment3Quantity: java.lang.Integer = null, payerClaimAdjustment3Amount: String = null,
                                         payerClaimAdjustment4Reason: String = null, payerClaimAdjustment4Quantity: java.lang.Integer = null, payerClaimAdjustment4Amount: String = null, payerClaimAdjustment5Reason: String = null,
                                         payerClaimAdjustment5Quantity: java.lang.Integer = null, payerClaimAdjustment5Amount: String = null, payerClaimAdjustment6Reason: String = null, payerClaimAdjustment6Quantity: java.lang.Integer = null, payerClaimAdjustment6Amount: String = null)

case class ClaimSubmission(claimType: String = null, claimFrequencyOfSubmissionCode: String = null, claimPatientAccountOrControlNumber: String = null, claimIcdVersionIndicator: String = null,
                           claimPayerClaimControlNumber: String = null, claimPriorAuthorizationNumber: String = null, claimFilingIndicatorCode: String = null)

case class ClaimSubmissionProf(claimPlaceOfServiceCode: String = null, claimCliaNumber: String = null)

case class ClaimSubmissionInst(claimTypeOfBillCode: String = null, claimStatementFromDate: String = null, claimStatementToDate: String = null)

case class ClaimFinancials(claimTotalBilledAmount: String = null, claimTotalPatientLiabilityAmount: String = null, claimTotalPatientCopayAmount: String = null, claimTotalAllowedAmount: String = null, claimTotalCobAmount: String = null,
                           claimTotalCoinsuranceAmount: String = null, claimTotalDeductibleAmount: String = null, `claimTotalNon‐CoveredAmount` : String = null, claimTotalCoveredAmount: String = null, claimTotalTaxAmount: String = null,
                           claimTotalDiscountAmount: String = null, claimTotalWithholdAmount: String = null, claimTotalOtherReductionAmount: String = null, claimTotalInterestAmount: String = null, claimTotalAdministrativeFeeAmount: String = null,
                           claimTotalOtherCarrierPaidAmount: String = null, claimTotalCapitationAmount: String = null, claimTotalNormalizedAmount: String = null, claimTotalPaidAmount: String = null)

case class MemberSubscriber(subscriberClientId: String = null, subscriberClientIdSourceSystem: String = null, subscriberHealthplanInsurerId: String = null, subscriberHealthplanInsurerName: String = null, subscriberPlanLob: String = null,
                            subscriberHealthplanContractId: String = null, subscriberHealthplanContractName: String = null, subscriberSubplanId: String = null, subscriberSubplanName: String = null, subscriberPlanProductType: String = null,
                            subscriberPlanFundingArrangementType: String = null, subscriberPlanState: String = null, subscriberEmployerMasterGroupId: String = null, subscriberEmployerMasterGroupName: String = null, subscriberEmployerGroupId: String = null,
                            subscriberEmployerGroupName: String = null, subscriberEmployerSubgroupId: String = null, subscriberEmployerSubgroupName: String = null, subscriberMasterClientId: String = null, subscriberMbi: String = null, subscriberHicn: String = null,
                            subscriberMedicaidId: String = null, subscriberFirstName: String = null, subscriberMiddleName: String = null, subscriberLastName: String = null, subscriberLastNameSuffix: String = null, subscriberDateOfBirth: String = null, subscriberGender: String = null,
                            subscriberStreetAddress1: String = null, subscriberStreetAddress2: String = null, subscriberCity: String = null, subscriberState: String = null, subscriberZip: String = null, subscriberCountry: String = null, subscriberPhone: String = null)

case class MemberPatient(patientClientId: String = null, patientClientIdSourceSystem: String = null, patientRelationshipToSubscriberCode: String = null, patientClientMasterId: String = null, patientMbi: String = null, patientHicn: String = null,
                         patientMedicaidId: String = null, patientFirstName: String = null, patientMiddleName: String = null, patientLastName: String = null, patientLastNameSuffix: String = null, patientDateOfBirth: String = null,
                         patientGender: String = null, patientStreetAddress1: String = null, patientStreetAddress2: String = null, patientCity: String = null, patientState: String = null, patientZip: String = null, patientCountry: String = null, patientPhone: String = null)

case class PatientVisit(patientAdmissionDate: String = null, patientDischargeDate: String = null, patientBenefitsAssignmentCertificationIndicator: String = null, patientReleaseOfInformationCode: String = null, patientAccidentState: String = null)

case class PatientVisitProf(patientAccidentDate: String = null, patientAccidentRelatedCause1: String = null, patientAccidentRelatedCause2: String = null)

case class PatientVisitInst(patientPriorityOrTypeOfAdmission: String = null, patientPointOfOriginOrSourceOfAdmission: String = null, patientAdmissionTime: String = null, patientDischargeTime: String = null, patientDischargeStatusCode: String = null)

case class ProviderBilling(billingProviderClientId: String = null, billingProviderClientIdSourceSystem: String = null, billingProviderNpi: String = null, billingProviderTin: String = null, billingProviderTaxonomyCode: String = null,
                           billingProviderSpecialtyCode: String = null, billingProviderAlternateId: String = null, billingProviderFirstName: String = null, billingProviderMiddleName: String = null, billingProviderLastOrOrganizationName: String = null,
                           billingProviderLastNameSuffix: String = null, billingProviderStreetAddress1: String = null, billingProviderStreetAddress2: String = null, billingProviderCity: String = null, billingProviderState: String = null, billingProviderZip: String = null, billingProviderCountry: String = null, billingPhone: String = null)

case class ProviderRendering(renderingProviderClientId: String = null, renderingProviderClientIdSourceSystem: String = null, renderingProviderNpi: String = null, renderingProviderTaxonomyCode: String = null, renderingProviderSpecialtyCode: String = null,
                             renderingProviderParIndicator: String = null, renderingProviderContractId: String = null, renderingProviderAcoDomesticStatusLevel1Code: String = null, renderingProviderAcoDomesticStatusLevel1Description: String = null,
                             renderingProviderAcoDomesticStatusLevel2Code: String = null, renderingProviderAcoDomesticStatusLevel2Description: String = null, renderingProviderAcoDomesticStatusLevel3Code: String = null, renderingProviderAcoDomesticStatusLevel3Description: String = null,
                             renderingProviderAssociatedGroupClientId: String = null, renderingProviderAlternateId: String = null, renderingProviderFirstName: String = null, renderingProviderMiddleName: String = null, renderingProviderLastOrOrganizationName: String = null,
                             renderingProviderLastNameSuffix: String = null, renderingProviderStreetAddress1: String = null, renderingProviderStreetAddress2: String = null, renderingProviderCity: String = null, renderingProviderState: String = null, renderingProviderZip: String = null, renderingProviderCountry: String = null)

case class ProviderServiceLocation(serviceLocationClientId: String = null, serviceLocationProviderClientIdSourceSystem: String = null, serviceLocationNpi: String = null, serviceLocationAlternateId: String = null, serviceLocationOrganizationName: String = null,
                                   serviceLocationStreetAddress1: String = null, serviceLocationStreetAddress2: String = null, serviceLocationCity: String = null, serviceLocationState: String = null, serviceLocationZip: String = null, serviceLocationCountry: String = null, servicePhone: String = null)

case class ProviderReferring(referringProviderClientId: String = null, referringProviderClientIdSourceSystem: String = null, referringProviderNpi: String = null, referringProviderAlternateId: String = null, referringProviderFirstName: String = null,
                             referringProviderMiddleName: String = null, referringProviderLastOrOrganizationName: String = null, referringProviderLastNameSuffix: String = null, referringProviderStreetAddress1: String = null, referringProviderStreetAddress2: String = null,
                             referringProviderCity: String = null, referringProviderState: String = null, referringProviderZip: String = null, referringProviderCountry: String = null, referringPhone: String = null)

case class ProviderProfPrimaryCare(primaryCareProviderClientId: String = null, primaryCareProviderClientIdSourceSystem: String = null, primaryCareProviderNpi: String = null, primaryCareProviderAlternateId: String = null, primaryCareProviderFirstName: String = null,
                                   primaryCareProviderMiddleName: String = null, primaryCareProviderLastOrOrganizationName: String = null, primaryCareProviderLastNameSuffix: String = null, primaryCareProviderStreetAddress1: String = null, primaryCareProviderStreetAddress2: String = null,
                                   primaryCareProviderCity: String = null, primaryCareProviderState: String = null, primaryCareProviderZip: String = null, primaryCareProviderCountry: String = null, primaryCarePhone: String = null)

case class ProviderProfSupervising(supervisingProviderClientId: String = null, supervisingProviderClientIdSourceSystem: String = null, supervisingProviderNpi: String = null, supervisingProviderAlternateId: String = null, supervisingProviderFirstName: String = null,
                                   supervisingProviderMiddleName: String = null, supervisingProviderLastOrOrganizationName: String = null, supervisingProviderLastNameSuffix: String = null, supervisingProviderStreetAddress1: String = null, supervisingProviderStreetAddress2: String = null,
                                   supervisingProviderCity: String = null, supervisingProviderState: String = null, supervisingProviderZip: String = null, supervisingProviderCountry: String = null, supervisingPhone: String = null)

case class ProviderInstAttending(attendingProviderClientId: String = null, attendingProviderClientIdSourceSystem: String = null, attendingProviderNpi: String = null, attendingProviderTaxonomyCode: String = null, attendingProviderSpecialtyCode: String = null,
                                 attendingProviderAlternateId: String = null, attendingProviderFirstName: String = null, attendingProviderMiddleName: String = null, attendingProviderLastOrOrganizationName: String = null, attendingProviderLastNameSuffix: String = null,
                                 attendingProviderStreetAddress1: String = null, attendingProviderStreetAddress2: String = null, attendingProviderCity: String = null, attendingProviderState: String = null, attendingProviderZip: String = null, attendingProviderCountry: String = null, attendingPhone: String = null)

case class ProviderInstOperating(operatingProviderClientId: String = null, operatingProviderClientIdSourceSystem: String = null, operatingProviderNpi: String = null, operatingProviderAlternateId: String = null, operatingProviderFirstName: String = null,
                                 operatingProviderMiddleName: String = null, operatingProviderLastOrOrganizationName: String = null, operatingProviderLastNameSuffix: String = null, operatingProviderStreetAddress1: String = null, operatingProviderStreetAddress2: String = null,
                                 operatingProviderCity: String = null, operatingProviderState: String = null, operatingProviderZip: String = null, operatingProviderCountry: String = null, operatingPhone: String = null)

case class HealthcareCodeCondition(healthcareCodeConditionSequenceNumber: java.lang.Integer = null, healthcareCodeConditionCode: String = null)

case class HealthcareCodeInstDrg(submittedDrgCode: String = null, submittedDrgGrouper: String = null, submittedDrgVersion: String = null, submittedDrgSeverityLevelOfIllness: String = null, submittedDrgOutlier: String = null, adjudicatedDrgCode: String = null,
                                 adjudicatedDrgWeight: String = null, adjudicatedDrgGrouper: String = null, adjudicatedDrgVersion: String = null, adjudicatedDrgSeverityLevelOfIllness: String = null, adjudicatedDrgOutlier: String = null, adjudicatedDrgCoveredDayCount: String = null, adjudicatedDrgNoncoveredDayCount: String = null)

case class HealthcareCodeInstAdmittingDx(admittingDiagnosisCode: String = null)

case class HealthcareCodeInstPrincipalDx(principalDiagnosisCode: String = null, principalDiagnosisPoaIndicator: String = null)

case class HealthcareCodeInstOtherDx(healthcareCodeInstOtherDxSequenceNumber: java.lang.Integer = null, healthcareCodeInstOtherDxCode: String = null, healthcareCodeInstOtherDxPoaIndicator: String = null)

case class HealthcareCodeInstPrincipalProcedure(principalProcedureCode: String = null, principalProcedureDate: String = null)

case class HealthcareCodeInstOtherProcedure(healthcareCodeInstOtherProcedureSequenceNumber: java.lang.Integer = null, healthcareCodeInstOtherProcedureCode: String = null, healthcareCodeInstOtherProcedureDate: String = null)

case class HealthcareCodeInstPatientReasonForVisit(patientReasonForVisit1Code: String = null, patientReasonForVisit2Code: String = null, patientReasonForVisit3Code: String = null)

case class HealthcareCodeInstExternalCauseOfInjury(healthcareCodeInstExternalCauseOfInjurySequenceNumber: java.lang.Integer = null, healthcareCodeInstExternalCauseOfInjuryCode: String = null, healthcareCodeInstExternalCauseOfInjuryPoaIndicator: String = null)

case class HealthcareCodeInstOccurrence(healthcareCodeInstOccurrenceSequenceNumber: java.lang.Integer = null, healthcareCodeInstOccurrenceCode: String = null, healthcareCodeInstOccurrenceDate: String = null)

case class HealthcareCodeInstOccurrenceSpan(healthcareCodeInstOccurrenceSpanSequenceNumber: java.lang.Integer = null, healthcareCodeInstOccurrenceSpanCode: String = null, healthcareCodeInstOccurrenceSpanFromDate: String = null, healthcareCodeInstOccurrenceSpanToDate: String = null)

case class HealthcareCodeInstValue(healthcareCodeInstValueSequenceNumber: java.lang.Integer = null, healthcareCodeInstValueCode: String = null, healthcareCodeInstValueAmount: String = null)

case class HealthcareCodeInstTreatment(healthcareCodeInstTreatmentSequenceNumber: java.lang.Integer = null, healthcareCodeInstTreatmentCode: String = null)

case class HealthcareCodeProfOtherDx(healthcareCodeProfOtherDxSequenceNumber: java.lang.Integer = null, healthcareCodeProfOtherDxCode: String = null)

case class HealthcareCodeProfAnesthesiaRelatedProcedure(anesthesiaRelatedSurgicalProcedure1: String = null, anesthesiaRelatedSurgicalProcedure2: String = null)

case class OtherPayerMember(otherPayerMemberId: String = null, otherPayerMemberRelationshipToSubscriberCode: String = null, otherPayerMemberInsuranceLob: String = null, otherPayerMemberInsuranceType: String = null, otherPayerMemberGroupNumber: String = null,
                            otherPayerMemberGroupName: String = null, otherPayerMemberPlanNumber: String = null, otherPayerMemberPlanName: String = null)

case class OtherPayerClaimAdjudication(otherPayerClaimId: String = null, otherPayerClaimAdjustmentIndicator: String = null, otherPayerClaimFilingIndicator: String = null, otherPayerClaimPriorAuthorizationNumber: String = null, otherPayerClaimReferralNumber: String = null,
                                       otherPayerClaimNoncoveredAmount: String = null, otherPayerClaimRemainingPatientLiabilityAmount: String = null, otherPayerClaimPaidAmount: String = null, otherPayerClaimPaidDate: String = null)

case class OtherPayerClaimAdjustment(otherPayerClaimAdjustmentRecordSequenceNumber: java.lang.Integer = null, otherPayerClaimAdjustmentGroupCode: String = null, otherPayerClaimAdjustment1Reason: String = null, otherPayerClaimAdjustment1Quantity: java.lang.Integer = null,
                                     otherPayerClaimAdjustment1Amount: String = null, otherPayerClaimAdjustment2Reason: String = null, otherPayerClaimAdjustment2Quantity: java.lang.Integer = null, otherPayerClaimAdjustment2Amount: String = null, otherPayerClaimAdjustment3Reason: String = null,
                                     otherPayerClaimAdjustment3Quantity: java.lang.Integer = null, otherPayerClaimAdjustment3Amount: String = null, otherPayerClaimAdjustment4Reason: String = null, otherPayerClaimAdjustment4Quantity: java.lang.Integer = null, otherPayerClaimAdjustment4Amount: String = null,
                                     otherPayerClaimAdjustment5Reason: String = null, otherPayerClaimAdjustment5Quantity: java.lang.Integer = null, otherPayerClaimAdjustment5Amount: String = null, otherPayerClaimAdjustment6Reason: String = null, otherPayerClaimAdjustment6Quantity: java.lang.Integer = null, otherPayerClaimAdjustment6Amount: String = null)

case class OtherPayer(otherPayerSequenceNumber: java.lang.Integer = null, otherPayerId: String = null, otherPayerName: String = null, otherPayerCobPaymentSequenceOrder: String = null, otherPayerMember: OtherPayerMember = null, otherPayerClaimAdjudication: OtherPayerClaimAdjudication = null, otherPayerClaimAdjustment: Seq[OtherPayerClaimAdjustment] = null)

case class ClaimHeaderClientFields(claimHeaderClientFieldsSequenceNumber: java.lang.Integer = null, claimHeaderClientFieldsLabel: String = null, claimHeaderClientFieldsValue: String = null, claimHeaderClientFieldsValueDescription: String = null)

case class PayerLine(payerLineNumber: String = null, payerLinePriorNumber: String = null, billingProviderLineControlNumber: String = null)

case class PayerLineImplementation(payerLineBypassIndicator: String = null, payerLineBypassReasonCode: String = null)

case class PayerLineAdjudication(payerAdjudicatedLineProcedureCode: String = null, payerAdjudicatedLineProcedureModifier1: String = null, payerAdjudicatedLineProcedureModifier2: String = null, payerAdjudicatedLineProcedureModifier3: String = null, payerAdjudicatedLineProcedureModifier4: String = null, payerAdjudicatedLineUnitsOfServiceQuantity: String = null,
                                 payerAdjudicatedLinePlaceOfServiceCode: String = null, payerLinePricingMethodology: String = null, payerLinePaymentCode: String = null, payerLineAdjudicationDate: String = null, payerLineAdjudicationStatusCode: String = null, payerLineAdjudicationReasonCode: String = null, payerLineAdjudicationRemarkCode: String = null, payerLinePaidDate: String = null)

case class PayerAdjudicatedLineInst(payerAdjudicatedLineRevenueCode: String = null)

case class PayerLineAdjustmentCarcCodes(payerClaimLineAdjustmentRecordSequenceNumber: java.lang.Integer = null, payerClaimLineAdjustmentGroupCode: String = null, payerClaimLineAdjustment1Reason: String = null, payerClaimLineAdjustment1Quantity: java.lang.Integer = null,
                                        payerClaimLineAdjustment1Amount: String = null, payerClaimLineAdjustment2Reason: String = null, payerClaimLineAdjustment2Quantity: java.lang.Integer = null, payerClaimLineAdjustment2Amount: String = null, payerClaimLineAdjustment3Reason: String = null, payerClaimLineAdjustment3Quantity: java.lang.Integer = null, payerClaimLineAdjustment3Amount: String = null, payerClaimLineAdjustment4Reason: String = null, payerClaimLineAdjustment4Quantity: java.lang.Integer = null, payerClaimLineAdjustment4Amount: String = null, payerClaimLineAdjustment5Reason: String = null, payerClaimLineAdjustment5Quantity: java.lang.Integer = null, payerClaimLineAdjustment5Amount: String = null, payerClaimLineAdjustment6Reason: String = null, payerClaimLineAdjustment6Quantity: java.lang.Integer = null, payerClaimLineAdjustment6Amount: String = null)

case class LineSubmission(lineServiceFromDate: String = null, lineServiceToDate: String = null, lineSubmittedProcedureCode: String = null, lineSubmittedProcedureCodeDescription: String = null, lineSubmittedProcedureModifier1: String = null,
                          lineSubmittedProcedureModifier2: String = null, lineSubmittedProcedureModifier3: String = null, lineSubmittedProcedureModifier4: String = null, lineSubmittedUnitsOfServiceQuantity: String = null, lineTypeOfServiceCode: String = null, lineLabBenefitManagementCode: String = null)

case class LineSubmissionInst(lineSubmittedRevenueCode: String = null)

case class LineSubmissionProf(linePlaceOfServiceCode: String = null, lineDiagnosisPointerOrCode1: String = null, lineDiagnosisPointerOrCode2: String = null, lineDiagnosisPointerOrCode3: String = null, lineDiagnosisPointerOrCode4: String = null, linePriorAuthorizationNumber: String = null)

case class LineDrug(lineDrugCodeType: String = null, lineDrugCode: String = null, lineDrugUnitOfMeasurementCode: String = null, lineDrugUnitCount: String = null, lineDrugSpecialtyDrugIndicator: String = null)

case class LineFinancials(lineBilledAmount: String = null, linePatientLiabilityAmount: String = null, `linePatientCo‐PayAmount`: String = null, lineAllowedAmount: String = null, lineCobAmount: String = null, lineCoinsuranceAmount: String = null,
                          lineDeductibleAmount: String = null, `lineNon‐CoveredAmount`: String = null, lineCoveredAmount: String = null, lineTaxAmount: String = null, lineDiscountAmount: String = null, lineWithholdAmount: String = null, lineOtherReductionAmount: String = null,
                          lineInterestAmount: String = null, lineAdministrativeFeeAmount: String = null, lineOtherCarrierPaidAmount: String = null, lineCapitationAmount: String = null, lineNormalizedAmount: String = null, linePaidAmount: String = null)

case class LineProviderRendering(lineRenderingProviderClientId: String = null, lineRenderingProviderClientIdSourceSystem: String = null, lineRenderingProviderNpi: String = null, lineRenderingProviderTaxonomyCode: String = null, lineRenderingProviderSpecialtyCode: String = null,
                                 lineRenderingProviderParIndicator: String = null, lineRenderingProviderContractId: String = null, lineRenderingProviderAcoDomesticStatusLevel1Code: String = null, lineRenderingProviderAcoDomesticStatusLevel1Description: String = null,
                                 lineRenderingProviderAcoDomesticStatusLevel2Code: String = null, lineRenderingProviderAcoDomesticStatusLevel2Description: String = null, lineRenderingProviderAcoDomesticStatusLevel3Code: String = null, lineRenderingProviderAcoDomesticStatusLevel3Description: String = null,
                                 lineRenderingProviderAssociatedGroupClientId: String = null, lineRenderingProviderAlternateId: String = null, lineRenderingProviderFirstName: String = null, lineRenderingProviderMiddleName: String = null, lineRenderingProviderLastOrOrganizationName: String = null,
                                 lineRenderingProviderLastNameSuffix: String = null, lineRenderingProviderStreetAddress1: String = null, lineRenderingProviderStreetAddress2: String = null, lineRenderingProviderCity: String = null, lineRenderingProviderState: String = null, lineRenderingProviderZip: String = null, lineRenderingProviderCountry: String = null, lineRenderingProviderPhone: String = null)

case class LineProviderReferring(lineReferringProviderClientId: String = null, lineReferringProviderClientIdSourceSystem: String = null, lineReferringProviderNpi: String = null, lineReferringProviderAlternateId: String = null, lineReferringProviderFirstName: String = null,
                                 lineReferringProviderMiddleName: String = null, lineReferringProviderLastOrOrganizationName: String = null, lineReferringProviderLastNameSuffix: String = null, lineReferringProviderStreetAddress1: String = null, lineReferringProviderStreetAddress2: String = null,
                                 lineReferringProviderCity: String = null, lineReferringProviderState: String = null, lineReferringProviderZip: String = null, lineReferringProviderCountry: String = null, lineReferringProviderPhone: String = null)

case class LineProivderProfServiceLocation(lineServiceLocationClientId: String = null, lineServiceLocationProviderClientIdSourceSystem: String = null, lineServiceLocationNpi: String = null, lineServiceLocationLastOrOrganizationName: String = null,
                                           lineServiceLocationStreetAddress1: String = null, lineServiceLocationStreetAddress2: String = null, lineServiceLocationCity: String = null, lineServiceLocationState: String = null, lineServiceLocationZip: String = null, lineServiceLocationCountry: String = null, lineServiceLocationPhone: String = null)

case class LineProviderProfOrdering(lineOrderingProviderClientId: String = null, lineOrderingProviderClientIdSourceSystem: String = null, lineOrderingProviderNpi: String = null, lineOrderingProviderAlternateId: String = null,
                                    lineOrderingProviderFirstName: String = null, lineOrderingProviderMiddleName: String = null, lineOrderingProviderLastOrOrganizationName: String = null, lineOrderingProviderLastNameSuffix: String = null, lineOrderingProviderStreetAddress1: String = null,
                                    lineOrderingProviderStreetAddress2: String = null, lineOrderingProviderCity: String = null, lineOrderingProviderState: String = null, lineOrderingProviderZip: String = null, lineOrderingProviderCountry: String = null, lineOrderingProviderPhone: String = null)

case class OtherPayerAdjudicatedLine(otherPayerAdjudicatedLineNumber: String = null, otherPayerAdjudicatedLineProcedureCode: String = null, otherPayerAdjudicatedLineProcedureModifier1: String = null, otherPayerAdjudicatedLineProcedureModifier2: String = null,
                                     otherPayerAdjudicatedLineProcedureModifier3: String = null, otherPayerAdjudicatedLineProcedureModifier4: String = null, otherPayerAdjudicatedLineUnitsOfServiceQuantity: String = null, otherPayerAdjudicatedLinePaidDate: String = null, otherPayerAdjudicatedLinePaidAmount: String = null, otherPayerAdjudicatedLinePatientLiabilityAmount: String = null)

case class OtherPayerAdjudicatedLineInst(otherPayerAdjudicatedLineRevenueCode: String = null)

case class OtherPayerLineAdjustment(otherPayerClaimLineAdjustmentRecordSequenceNumber: java.lang.Integer = null, otherPayerClaimLineAdjustmentGroupCode: String = null, otherPayerClaimLineAdjustment1Reason: String = null, otherPayerClaimLineAdjustment1Quantity: java.lang.Integer = null,
                                    otherPayerClaimLineAdjustment1Amount: String = null, otherPayerClaimLineAdjustment2Reason: String = null, otherPayerClaimLineAdjustment2Quantity: java.lang.Integer = null, otherPayerClaimLineAdjustment2Amount: String = null, otherPayerClaimLineAdjustment3Reason: String = null,
                                    otherPayerClaimLineAdjustment3Quantity: java.lang.Integer = null, otherPayerClaimLineAdjustment3Amount: String = null, otherPayerClaimLineAdjustment4Reason: String = null, otherPayerClaimLineAdjustment4Quantity: java.lang.Integer = null, otherPayerClaimLineAdjustment4Amount: String = null,
                                    otherPayerClaimLineAdjustment5Reason: String = null, otherPayerClaimLineAdjustment5Quantity: java.lang.Integer = null, otherPayerClaimLineAdjustment5Amount: String = null, otherPayerClaimLineAdjustment6Reason: String = null, otherPayerClaimLineAdjustment6Quantity: java.lang.Integer = null, otherPayerClaimLineAdjustment6Amount: String = null)

case class LineClientFields(lineClientFieldsSequenceNumber: java.lang.Integer = null, lineClientFieldsLabel: String = null, lineClientFieldsValue: String = null, lineClientFieldsValueDescription: String = null)

case class OtherPayerLine(otherPayerLineSequenceNumber: java.lang.Integer = null, otherPayerId: String = null, otherPayerAdjudicatedLine: OtherPayerAdjudicatedLine = null, otherPayerAdjudicatedLineInst: OtherPayerAdjudicatedLineInst = null, otherPayerLineAdjustment: Seq[OtherPayerLineAdjustment] = null )

case class ClaimLine(lineSequenceNumber: java.lang.Integer = null, payerLine: PayerLine = null, payerLineImplementation: PayerLineImplementation = null, payerLineAdjudication: PayerLineAdjudication = null, payerAdjudicatedLineInst: PayerAdjudicatedLineInst = null, payerLineAdjustmentCarcCodes: Seq[PayerLineAdjustmentCarcCodes] = null,
                     lineSubmission: LineSubmission = null, lineSubmissionInst: LineSubmissionInst = null, lineSubmissionProf: LineSubmissionProf = null, lineDrug: LineDrug = null, lineFinancials: LineFinancials = null, lineProviderRendering: LineProviderRendering = null, lineProviderReferring: LineProviderReferring = null,
                     lineProivderProfServiceLocation: LineProivderProfServiceLocation = null, lineProviderProfOrdering: LineProviderProfOrdering = null,  otherPayerLine: Seq[OtherPayerLine] = null, lineClientFields: Seq[LineClientFields] = null)


case class medical_etl(payer: Payer = null, payerClaimAdjudication: PayerClaimAdjudication = null, payerClaimImplementation: PayerClaimImplementation = null, payerClaimAdjustmentCarcCodes: Seq[PayerClaimAdjustmentCarcCodes], claimSubmission: ClaimSubmission = null, claimSubmissionProf: ClaimSubmissionProf = null,
                       claimSubmissionInst: ClaimSubmissionInst = null, claimFinancials: ClaimFinancials = null, memberSubscriber: MemberSubscriber = null, memberPatient: MemberPatient = null, patientVisit: PatientVisit = null, patientVisitProf: PatientVisitProf = null, patientVisitInst: PatientVisitInst = null,
                       providerBilling: ProviderBilling = null, providerRendering: ProviderRendering = null, providerServiceLocation: ProviderServiceLocation = null, providerReferring: ProviderReferring = null, providerProfPrimaryCare: ProviderProfPrimaryCare = null, providerProfSupervising: ProviderProfSupervising = null,
                       providerInstAttending: ProviderInstAttending = null, providerInstOperating: ProviderInstOperating = null, healthcareCodeCondition: Seq[HealthcareCodeCondition], healthcareCodeInstDrg: HealthcareCodeInstDrg = null, healthcareCodeInstAdmittingDx: HealthcareCodeInstAdmittingDx = null,
                       healthcareCodeInstPrincipalDx: HealthcareCodeInstPrincipalDx = null, healthcareCodeInstOtherDx: Seq[HealthcareCodeInstOtherDx] = null, healthcareCodeInstPrincipalProcedure: HealthcareCodeInstPrincipalProcedure = null, healthcareCodeInstOtherProcedure: Seq[HealthcareCodeInstOtherProcedure] = null,
                       healthcareCodeInstPatientReasonForVisit: HealthcareCodeInstPatientReasonForVisit = null, healthcareCodeInstExternalCauseOfInjury: Seq[HealthcareCodeInstExternalCauseOfInjury] = null, healthcareCodeInstOccurrence: Seq[HealthcareCodeInstOccurrence] = null, healthcareCodeInstOccurrenceSpan: Seq[HealthcareCodeInstOccurrenceSpan] = null,
                       healthcareCodeInstValue: Seq[HealthcareCodeInstValue] = null, healthcareCodeInstTreatment: Seq[HealthcareCodeInstTreatment] = null, healthcareCodeProfOtherDx: Seq[HealthcareCodeProfOtherDx] = null, healthcareCodeProfAnesthesiaRelatedProcedure: HealthcareCodeProfAnesthesiaRelatedProcedure = null, otherPayer: Seq[OtherPayer] = null,
                       claimHeaderClientFields: Seq[ClaimHeaderClientFields] = null, claimLine: Seq[ClaimLine] = null)

/******************************* Case Classes for defining schemas for Int_Claim_Pharm *****************************/
case class PharmPayer(payerId: String = null, payerName: String = null)

case class RxClaimFinancials(claimDispensingCost:String=null,claimIngredientCost:String=null,claimBilledAmount:String=null,claimPatientLiabilityAmount:String=null,claimCopayAmount:String=null,claimAllowedAmount:String=null,claimCobAmount:String=null,claimOtherCarrierPaymentAmount:String=null,claimCoinsuranceAmount:String=null,claimDeductibleAmount:String=null,claimNonCoveredAmount:String=null,claimCoveredAmount:String=null,claimSalesTaxAmount:String=null,claimAdministrativeFeeAmount:String=null,claimOtherAmount:String=null,claimPaidAmount:String=null,claimNormalizedAmount:String=null)

case class PayerAdjudication (payerAdjudicationPlatformId:String=null,payerClaimId:String=null,payerClaimProcessedDate:String=null,payerClaimPaidDate:String=null,payerClaimVoidReplaceIndicator:String=null,payerClaimDeniedFlag:String=null,payerDrugFormularyCode:String=null,payerCapitationIndicator:String=null,payerSpecialtyPharmacyIndicator:String=null, `payerClaimVoid/ReplaceIndicator`:String=null)

case class Prescription (prescriptionNumber:String=null,prescriptionDate:String=null,prescriptionDispensingStatus:String=null,prescriptionRefillNumber:String=null,prescriptionDispensedAsWrittenIndicator:String=null,`prescriptionMedi-SpanGpiNumber`:String=null,prescriptionFirstDataBankGsnNumber:String=null,prescriptionDrugCode:String=null,prescriptionQuantity:String=null,prescriptionDateFilled:String=null,prescriptionDaysSupply:String=null,prescriptionCountOfEncounters:String=null,prescriptionRelatedSupplyFlag:String=null)

case class MemberPatientClient (memberClientId:String=null,memberClientMasterId:String=null,memberClientIdSourceSystem:String=null,memberHealthplanContractId:String=null,memberFirstName:String=null,memberMiddleName:String=null,memberLastName:String=null,memberLastNameSuffix:String=null,memberGender:String=null,memberDateOfBirth:String=null,memberStreet1Address:String=null,memberStreet2Address:String=null,memberCity:String=null,memberState:String=null,memberZip:String=null,memberCountry:String=null)

case class ProviderPharmacy (pharmacyClientId:String=null,pharmacyNpi:String=null,pharmacyFulfillmentChannel:String=null,pharmacyNetworkPaidParStatus:String=null,pharmacyAcoDomesticStatusLevel1Code:String=null,pharmacyAcoDomesticStatusLevel1Description:String=null,pharmacyAcoDomesticStatusLevel2Code:String=null,pharmacyAcoDomesticStatusLevel2Description:String=null,pharmacyAcoDomesticStatusLevel3Code:String=null,pharmacyAcoDomesticStatusLevel3Description:String=null,pharmacyOrganizationName:String=null,pharmacyAddressStreet1:String=null,pharmacyAddressStreet2:String=null,pharmacyCity:String=null,pharmacyState:String=null,pharmacyZip:String=null,pharmacyPhone:String=null)

case class ProviderPrescribing (prescribingProviderClientId:String=null,prescribingProviderNpi:String=null,prescribingProviderDeaNumber:String=null,prescribingProviderAssociatedProviderGroupClientId:String=null,prescribingProviderNetworkProviderParStatus:String=null,prescribingProviderAcoDomesticStatusLevel1Code:String=null,prescribingProviderAcoDomesticStatusLevel1Description:String=null,prescribingProviderAcoDomesticStatusLevel2Code:String=null,prescribingProviderAcoDomesticStatusLevel2Description:String=null,prescribingProviderAcoDomesticStatusLevel3Code:String=null,prescribingProviderAcoDomesticStatusLevel3Description:String=null,prescribingProviderFirstName:String=null,prescribingProviderMiddleName:String=null,prescribingProviderLastName:String=null,prescribingProviderLastNameSuffix:String=null,prescribingProviderPhone:String=null)

case class RxClaimClientFields(rxClaimClientFieldSequenceNumber:String=null,rxClaimClientFieldLabel:String=null,rxClaimClientFieldValue:String=null,rxClaimClientFieldValueDescription:String=null)

case class PharmaRecord(payer: PharmPayer=null,rxClaimFinancials: RxClaimFinancials = null, payerAdjudication: PayerAdjudication = null, prescription: Prescription = null,
                        memberPatient: MemberPatientClient = null, providerPharmacy: ProviderPharmacy = null, providerPrescribing: ProviderPrescribing = null,rxClaimClientFields: Seq[RxClaimClientFields]=null  )

/*********************************************************************************************************************/

/******************************* Case Classes for defining schemas for Int_Claim_Labresult ****************************/

case class LabTest(labTestRecordSequenceNumber:String=null,labTestLoinc:String=null,labTestRecordId:String=null,labTestRecordSourceSystem:String=null,labTestDateOfService:String=null,labTestResultDate:String=null,labTestResultsText:String=null,labTestResultsNumeric:String=null,labTestResultsUnitOfMeasure:String=null,labTestReferenceRange:String=null,labTestSpecimenType:String=null,labTestFacilityId:String=null,labTestFacilityName:String=null,labTestOrderingProviderClientId:String=null,labTestOrderingProviderClientIdSourceSystem:String=null,labTestOrderDate:String=null,labTestVendorSupplementalDataSource:String=null,labTestProcedureCodeQualifier:String=null,labTestProcedureCode:String=null,`labTestRecordVoid/ReplaceIndicator`:String=null, labTestClientFields:Seq[LabTestClientFields] = null) //changed labTestRecordVoidORReplaceIndicator to labTestRecordVoidReplaceIndicator

case class LabTestClientFields(labTestClientFieldValueDescription: String = null, labTestClientFieldSequenceNumber: String = null, labTestClientFieldLabel: String = null, labTestClientFieldValue: String = null)

case class Insurer(insurerId: String = null,insurerName:String=null)

case class Member(memberClientId:String=null,memberClientIdSourceSystem: String = null, labTest:Seq[LabTest] = null)

case class LabRecord(insurer:Insurer = null, member:Member = null)

/******************************* Case Classes for defining schemas for Plan.json ****************************/

case class PlanInsurer(insurerId: String = null,insurerName:String=null,insurerTin:String=null)

case class Healthplan(healthplanContractId: String=null, healthplanDescription: String=null, healthplanEffectiveDate: String=null, healthplanLob: String=null, healthplanMarketingName: String=null, healthplanTerminationDate: String=null, subplan:Seq[Subplan] = null, healthplanClientFields:Seq[HealthplanClientFields] = null)

case class SubplanBenefitFlag(subplanBenefitFlagRecordSequenceNumber:java.lang.Integer=null,subplanBenefitFlag:String=null,subplanBenefitFlagQualifier:String=null,subplanBenefitFlagClientDefinedValueDescription:String=null)

case class HealthplanClientFields(healthplanClientFieldLabel:String=null, healthplanClientFieldValue:String=null)

case class CommercialAcaClientFields(commercialAcaClientFieldLabel:String=null, commercialAcaClientFieldValue:String=null)

case class Subplan(subplanFundingArrangementType:String=null, subplanDesignTypeLevel1Code:String=null, subplanDesignTypeLevel1Description:String=null, subplanDesignTypeLevel2Code:String=null, subplanDesignTypeLevel2Description:String=null, subplanDesignTypeLevel3Code:String=null, subplanDesignTypeLevel3Description:String=null, subplanBrandedName: String=null, subplanCmsName: String=null, subplanMedicareAdvantagePlanType: String=null, subplanProductType: String=null, subplanRecordEffectiveDate: String=null, subplanRecordSequenceNumber:String=null, subplanRecordExpirationDate: String=null, subplanId:String=null,subplanSpecialNeedsPlanIndicator: String=null, subplanSpecialNeedsPlanType: String=null, subplanState: String=null,subplanBenefitFlag:Seq[SubplanBenefitFlag]=null)

case class CommercialAcaBenefitFlag(commercialAcaBenefitFlagRecordSequenceNumber:java.lang.Integer=null, commercialAcaBenefitFlagIndicator:String=null,commercialAcaBenefitFlagType:String=null,commercialAcaBenefitClientCustomBenefitTypeDescription:String=null)

case class CommercialAca(commercialAcaHiosPlanId: String = null, `commercialAcaChild-OnlyOffering`: String = null,commercialAcaBenefitFlag:Seq[CommercialAcaBenefitFlag]=null, commercialAcaClientFields:Seq[CommercialAcaClientFields] = null, commercialAcaPlanType: String = null,commercialAcaRecordSequenceNumber:String=null,commercialAcaRecordEffectiveDate:String=null,commercialAcaRecordExpirationDate:String=null)

case class ClientDefinedBenefitPackageLevel(clientDefinedBenefitPackageLevel1Code:String = null, clientDefinedBenefitPackageLevel1CodeDescription:String = null, clientDefinedBenefitPackageLevel2Code:String = null, clientDefinedBenefitPackageLevel2CodeDescription:String = null, clientDefinedBenefitPackageLevel3Code:String = null, clientDefinedBenefitPackageLevel3CodeDescription:String = null,clientDefinedBenefitPackageLevelRecordSequenceNumber:String=null,clientDefinedBenefitPackageLevelRecordEffectiveDate:String=null,clientDefinedBenefitPackageLevelRecordExpirationDate:String=null)

case class PlanRecord(insurer:PlanInsurer = null, healthplan:Healthplan = null, commercialAca:Seq[CommercialAca] = null, clientDefinedBenefitPackageLevel: Seq[ClientDefinedBenefitPackageLevel] = null)

/*********************************************************************************************************************/

// COMMAND ----------

